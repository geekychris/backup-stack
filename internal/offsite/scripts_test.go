package offsite

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const scriptsDir = "../../scripts"

func runScript(t *testing.T, name string, args ...string) (string, error) {
	t.Helper()
	out, err := exec.Command("bash", append([]string{filepath.Join(scriptsDir, name)}, args...)...).CombinedOutput()
	return string(out), err
}

func TestScripts(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("no bash")
	}
	for _, s := range []string{"onboard-pi-sf.sh", "offsite-restore-drill.sh"} {
		if out, err := exec.Command("bash", "-n", filepath.Join(scriptsDir, s)).CombinedOutput(); err != nil {
			t.Errorf("bash -n %s: %v\n%s", s, err, out)
		}
		if sc, err := exec.LookPath("shellcheck"); err == nil {
			if out, err := exec.Command(sc, filepath.Join(scriptsDir, s)).CombinedOutput(); err != nil {
				t.Errorf("shellcheck %s:\n%s", s, out)
			}
		}
	}
}

func TestOnboardDryRun(t *testing.T) {
	dir := t.TempDir()
	pub := filepath.Join(dir, "k.pub")
	if err := os.WriteFile(pub, []byte("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIexample backup@belmont\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(dir, "srv", "backup-offsite")
	out, err := runScript(t, "onboard-pi-sf.sh", "--dry-run", "--pubkey-file", pub, "--base", base, "--min-free-gb", "0", "--user", "bkpnosuchuser")
	if err != nil {
		t.Fatalf("dry run failed: %v\n%s", err, out)
	}
	for _, want := range []string{"[dry-run] would: create system account", "ChrootDirectory " + base, "ForceCommand internal-sftp", "PasswordAuthentication no", "sshd -t"} {
		if !strings.Contains(out, want) {
			t.Errorf("dry-run output lacks %q:\n%s", want, out)
		}
	}
	if _, err := os.Stat(base); err == nil {
		t.Error("dry run created the base directory")
	}
	// Bad keys are refused.
	for name, content := range map[string]string{
		"private": "-----BEGIN PRIVATE" + " KEY-----\nxx\n", "two": "ssh-ed25519 AAAA a\nssh-ed25519 BBBB b\n",
		"options": "command=\"rm -rf /\" ssh-ed25519 AAAA a\n",
	} {
		p := filepath.Join(dir, name+".pub")
		_ = os.WriteFile(p, []byte(content), 0o644)
		if out, err := runScript(t, "onboard-pi-sf.sh", "--dry-run", "--pubkey-file", p, "--base", base, "--min-free-gb", "0"); err == nil {
			t.Errorf("%s key accepted:\n%s", name, out)
		}
	}
	// Not root and not dry-run: refused.
	if os.Getuid() != 0 {
		if _, err := runScript(t, "onboard-pi-sf.sh", "--pubkey-file", pub, "--base", base); err == nil {
			t.Error("ran without root")
		}
	}
}

func TestRestoreDrillRefusesNonScratch(t *testing.T) {
	for _, db := range []string{"prod", "postgres", "cloudws", "scratch", "scratch_UPPER", "scratch_x; drop database y"} {
		out, err := runScript(t, "offsite-restore-drill.sh", "--object", "db/a.sql", "--scratch-db", db, "--job", "sync_x")
		if err == nil || !strings.Contains(out, "--scratch-db must match") {
			t.Errorf("db %q not refused: %v\n%s", db, err, out)
		}
	}
}
