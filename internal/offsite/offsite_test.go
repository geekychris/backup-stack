package offsite

import (
	"crypto/rand"
	"encoding/hex"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/geekychris/backup-stack/internal/offsite/sftptest"
)

func TestMain(m *testing.M) {
	sftptest.ServeIfRequested()
	os.Exit(m.Run())
}

func randHex(t testing.TB) string {
	t.Helper()
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

func goodConfig() Config {
	return Config{Addr: "pi-sf.example:2222", User: "backup-offsite", Path: "/repo"}
}

func TestConfigValidate(t *testing.T) {
	if err := goodConfig().Validate(); err != nil {
		t.Fatalf("good config rejected: %v", err)
	}
	cases := map[string]func(*Config){
		"missing addr":     func(c *Config) { c.Addr = "" },
		"missing user":     func(c *Config) { c.User = "" },
		"missing path":     func(c *Config) { c.Path = "" },
		"relative path":    func(c *Config) { c.Path = "repo" },
		"option-ish host":  func(c *Config) { c.Addr = "-oProxyCommand=x" },
		"option-ish user":  func(c *Config) { c.User = "-oFoo" },
		"space in path":    func(c *Config) { c.Path = "/re po" },
		"negative daily":   func(c *Config) { c.KeepDaily = -1 },
		"negative limit":   func(c *Config) { c.LimitUploadKiBps = -5 },
		"negative first":   func(c *Config) { c.FirstRunLimitKiBps = -5 },
		"shell chars host": func(c *Config) { c.Addr = "h;rm" },
	}
	for name, mut := range cases {
		c := goodConfig()
		mut(&c)
		if err := c.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestSFTPCommand(t *testing.T) {
	key, kh := "/etc/off/id_ed25519", "/etc/off/known_hosts"
	cmd, err := SFTPCommand(goodConfig(), Auth{PasswordFile: "/etc/off/password", PrivateKeyPath: key, KnownHostsPath: kh})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"BatchMode=yes", "StrictHostKeyChecking=yes", "IdentitiesOnly=yes", "-i " + key,
		"UserKnownHostsFile=" + kh, "-p 2222", "backup-offsite@pi-sf.example -s sftp", "-F /dev/null"} {
		if !strings.Contains(cmd, want) {
			t.Errorf("sftp command lacks %q: %s", want, cmd)
		}
	}
	if strings.Contains(cmd, "password") || strings.Contains(cmd, "StrictHostKeyChecking=no") {
		t.Errorf("sftp command unexpected content: %s", cmd)
	}
	if _, err := SFTPCommand(goodConfig(), Auth{PrivateKeyPath: key}); err == nil {
		t.Error("missing known_hosts accepted")
	}
	if _, err := SFTPCommand(goodConfig(), Auth{KnownHostsPath: kh}); err == nil {
		t.Error("missing key accepted (no fallback to the lab key)")
	}
}

func TestBuildArgs(t *testing.T) {
	pw := randHex(t)
	c := &Client{Config: goodConfig(), Auth: Auth{PasswordFile: "/etc/off/password"}, sftpCmd: "ssh x", secrets: []string{pw}}
	all := map[string][]string{
		"probe": c.ProbeArgs(), "init": c.InitArgs(), "snapshots": c.SnapshotsArgs(false),
		"backup": c.BackupArgs("/stage", 100), "forget": c.ForgetArgs(false), "prune": c.ForgetArgs(true),
		"check": c.CheckArgs(), "restore": c.RestoreArgs("latest", "/t", []string{"/a"}),
	}
	for name, a := range all {
		i := slices.Index(a, "--password-file")
		if i < 0 || a[i+1] != "/etc/off/password" {
			t.Errorf("%s: no --password-file: %v", name, a)
		}
		if strings.Contains(strings.Join(a, " "), pw) {
			t.Errorf("%s: password in argv", name)
		}
		if !slices.Contains(a, "sftp.command=ssh x") {
			t.Errorf("%s: no sftp.command", name)
		}
	}
	for _, name := range []string{"backup", "forget", "prune"} {
		a := all[name]
		if !slices.Contains(a, "--json") || !slices.Contains(a, "--host") || !slices.Contains(a, SnapshotHost) {
			t.Errorf("%s: want --json and --host %s: %v", name, SnapshotHost, a)
		}
	}
	if !slices.Contains(all["backup"], "--limit-upload") {
		t.Error("limit-upload missing when > 0")
	}
	if slices.Contains(c.BackupArgs("/stage", 0), "--limit-upload") {
		t.Error("limit-upload present when 0")
	}
	if slices.Contains(all["forget"], "--prune") || !slices.Contains(all["prune"], "--prune") {
		t.Error("--prune must be only in the maintenance forget")
	}
	for _, want := range []string{"--keep-daily", "14", "--keep-weekly", "8", "--keep-monthly", "12"} {
		if !slices.Contains(all["forget"], want) {
			t.Errorf("forget lacks %s", want)
		}
	}
	if !slices.Contains(all["check"], "--read-data-subset=5%") {
		t.Error("check lacks read-data-subset")
	}
	if got := c.Config.Repo(); got != "sftp:backup-offsite@pi-sf.example:/repo" {
		t.Errorf("repo = %s", got)
	}
}

func TestParseStatus(t *testing.T) {
	l := ParseLine([]byte(`{"message_type":"status","percent_done":0.25,"total_files":10,"files_done":2,"total_bytes":1000,"bytes_done":250,"seconds_remaining":9}`))
	if l.Kind != "status" || l.Progress.Percent != 25 || l.Progress.BytesDone != 250 || l.Progress.FilesTotal != 10 || l.Progress.SecondsRemaining != 9 {
		t.Errorf("status: %+v", l.Progress)
	}
	l = ParseLine([]byte(`{"message_type":"summary","files_new":1,"files_changed":2,"files_unmodified":7,"data_added":500,"data_added_packed":300,"total_bytes_processed":9000,"snapshot_id":"abc"}`))
	if l.Kind != "summary" || l.Summary.FilesNew != 1 || l.Summary.FilesChanged != 2 || l.Summary.FilesUnmodified != 7 || l.Summary.DataAdded != 300 || l.Summary.SnapshotID != "abc" {
		t.Errorf("summary: %+v", l.Summary)
	}
	l = ParseLine([]byte(`{"message_type":"error","error":{"message":"boom"},"during":"archival","item":"/x"}`))
	if l.Kind != "error" || l.Error != "archival: boom (/x)" {
		t.Errorf("error: %+v", l)
	}
	for _, junk := range []string{"", "not json", `{"message_type":"verbose_status"}`, `[1,2]`} {
		if ParseLine([]byte(junk)).Kind != "other" {
			t.Errorf("%q not tolerated", junk)
		}
	}
}

func TestExitClassification(t *testing.T) {
	want := map[int]ExitKind{0: ExitOK, 3: ExitIncomplete, 10: ExitNoRepo, 11: ExitLocked, 12: ExitWrongPassword, 1: ExitFatal, 2: ExitFatal, 130: ExitFatal}
	for code, k := range want {
		if got := Classify(code); got != k {
			t.Errorf("exit %d = %v, want %v", code, got, k)
		}
	}
}

func TestRedact(t *testing.T) {
	pw, keyBody := randHex(t), "AAAA"+randHex(t)
	pem := sftptest.PEM(keyBody)
	secrets := []string{pw, pem, "/etc/off/password", ""}
	for _, msg := range []string{
		"wrong password " + pw,
		"read /etc/off/password: denied",
		"key was\n" + pem + "\nend",
		"half key " + strings.Split(pem, "\n")[0] + "\n" + keyBody,
		"repeat " + pw + pw,
	} {
		got := Redact(msg, secrets)
		for _, s := range []string{pw, keyBody, "/etc/off/password"} {
			if strings.Contains(got, s) {
				t.Errorf("%q leaked %q: %q", msg, s, got)
			}
		}
		if !strings.Contains(got, "***") {
			t.Errorf("%q: nothing redacted: %q", msg, got)
		}
	}
	long := Redact(strings.Repeat("x", 5000), nil)
	if len(long) > MaxMessageLen+4 {
		t.Errorf("not truncated: %d", len(long))
	}
	if Redact("plain message", secrets) != "plain message" {
		t.Error("clean message altered")
	}
}
