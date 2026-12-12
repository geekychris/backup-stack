package sync

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	stdsync "sync"
	"testing"
	"time"

	"github.com/geekychris/backup-stack/internal/filter"
	"github.com/geekychris/backup-stack/internal/offsite"
	"github.com/geekychris/backup-stack/internal/offsite/sftptest"
	"github.com/geekychris/backup-stack/internal/store"
)

func TestMain(m *testing.M) {
	sftptest.ServeIfRequested()
	os.Exit(m.Run())
}

func rnd(t testing.TB, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

// modObjects is an ObjectStore whose objects carry LastModified times.
type modObjects struct {
	mu   stdsync.Mutex
	objs map[string]modObj
}
type modObj struct {
	data []byte
	mod  time.Time
}

func newModObjects() *modObjects { return &modObjects{objs: map[string]modObj{}} }

func (o *modObjects) put(key, data string, mod time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.objs[key] = modObj{[]byte(data), mod}
}
func (o *modObjects) List(_ context.Context, prefix string) ([]ObjectInfo, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []ObjectInfo
	for k, v := range o.objs {
		if strings.HasPrefix(k, prefix) {
			out = append(out, ObjectInfo{Key: k, Size: int64(len(v.data)), LastModified: v.mod})
		}
	}
	return out, nil
}
func (o *modObjects) Get(_ context.Context, key string) (io.ReadCloser, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	v, ok := o.objs[key]
	if !ok {
		return nil, fmt.Errorf("no object %q", key)
	}
	return io.NopCloser(bytes.NewReader(v.data)), nil
}
func (o *modObjects) Put(_ context.Context, key string, r io.Reader, _ int64) error {
	b, _ := io.ReadAll(r)
	o.put(key, string(b), time.Now())
	return nil
}
func (o *modObjects) Delete(_ context.Context, key string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.objs, key)
	return nil
}

type fakeClock struct {
	mu stdsync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(time.Millisecond)
	return c.t
}
func (c *fakeClock) Advance(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

// rig is a Runner wired to an in-memory bucket, a staging directory and a
// restic repository on a local SFTP server (or a fake restic binary).
type rig struct {
	t          *testing.T
	st         *store.Store
	r          *Runner
	objs       *modObjects
	clock      *fakeClock
	repo       string
	password   string
	pwFile     string
	keyBody    string
	keyFile    string
	job        *store.SyncJob
	logBuf     *bytes.Buffer
	freeBytes  uint64
	resticPath string
	dbPath     string
}

func newRig(t *testing.T, restic string, destExtra map[string]any) *rig {
	t.Helper()
	dir := t.TempDir()
	g := &rig{t: t, objs: newModObjects(), repo: filepath.Join(dir, "repo"), password: rnd(t, 16), keyBody: base64.StdEncoding.EncodeToString([]byte(rnd(t, 48))), resticPath: restic}
	g.pwFile = filepath.Join(dir, "password")
	g.keyFile = filepath.Join(dir, "id_key")
	if err := os.WriteFile(g.pwFile, []byte(g.password), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(g.keyFile, []byte(sftptest.PEM(g.keyBody)), 0o600); err != nil {
		t.Fatal(err)
	}
	var err error
	g.dbPath = filepath.Join(dir, "backup-stack.db")
	g.st, err = store.Open(context.Background(), g.dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { g.st.Close() })
	g.clock = &fakeClock{t: time.Date(2026, 12, 12, 2, 0, 0, 0, time.UTC)}
	g.st.Now = g.clock.Now
	g.logBuf = &bytes.Buffer{}
	g.freeBytes = 1 << 40
	g.r = &Runner{
		Store: g.st, ResticPath: restic, Now: g.clock.Now,
		Logger:   slog.New(slog.NewTextHandler(g.logBuf, nil)),
		OpenTree: func(_ context.Context, e Endpoint) (Tree, error) { return &S3Tree{Store: g.objs}, nil },
		Offsite: ResticSettings{
			PasswordFile: g.pwFile, PrivateKeyPath: g.keyFile, KnownHostsPath: filepath.Join(dir, "known_hosts"),
			StagingDir: filepath.Join(dir, "staging"), CacheDir: filepath.Join(dir, "cache"),
			SFTPCommand: sftptest.Command(t), CheckSubset: "100%",
			FreeBytes: func(string) (uint64, error) { return g.freeBytes, nil },
		},
	}
	dst := map[string]any{"type": "restic", "addr": "pi-sf.example", "user": "backup-offsite", "path": g.repo}
	for k, v := range destExtra {
		dst[k] = v
	}
	db, _ := json.Marshal(dst)
	g.job = &store.SyncJob{
		ID: "sync_off", Name: "offsite", SourceConfig: json.RawMessage(`{"type":"s3","bucket":"lab-backups"}`),
		DestConfig: db, Enabled: true,
	}
	if err := g.st.CreateSyncJob(context.Background(), g.job); err != nil {
		t.Fatal(err)
	}
	return g
}

func (g *rig) run() *store.SyncRun {
	g.t.Helper()
	g.clock.Advance(time.Hour)
	run, err := g.r.Run(context.Background(), g.job)
	if err != nil {
		g.t.Fatal(err)
	}
	return run
}

func (g *rig) mustSucceed(run *store.SyncRun) {
	g.t.Helper()
	if run.State != store.StateSucceeded {
		g.t.Fatalf("run %s: %s (%+v)", run.State, run.Error, run.Stats)
	}
}

func (g *rig) client() *offsite.Client {
	g.t.Helper()
	e, _ := ParseEndpoint(g.job.DestConfig)
	c := &offsite.Client{
		Binary: g.resticPath, Config: e.Restic().WithDefaults(),
		Auth:        offsite.Auth{PasswordFile: g.pwFile, PrivateKeyPath: g.keyFile},
		SFTPCommand: sftptest.Command(g.t), CacheDir: g.r.Offsite.CacheDir, CheckSubset: "100%",
	}
	if err := c.Prepare(); err != nil {
		g.t.Fatal(err)
	}
	return c
}

func (g *rig) snapshots() []offsite.Snapshot {
	g.t.Helper()
	s, res, err := g.client().Snapshots(context.Background(), false)
	if err != nil || res.ExitCode != 0 {
		g.t.Fatalf("snapshots: %v %+v", err, res)
	}
	return s
}

var t0 = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

func TestBackupIncrementalSFTP(t *testing.T) {
	g := newRig(t, sftptest.Restic(t), nil)
	g.objs.put("a.sql", "alpha dump", t0)
	g.objs.put("k8s/ns.yaml", "kind: Namespace", t0)
	g.objs.put("mirror/cfg.md", "config", t0)

	run1 := g.run()
	g.mustSucceed(run1)
	if run1.Method != MethodResticMaint || run1.Stats.Files != 3 {
		t.Fatalf("first run: method %s stats %+v", run1.Method, run1.Stats)
	}
	if n := len(g.snapshots()); n != 1 {
		t.Fatalf("snapshots = %d", n)
	}

	run2 := g.run() // nothing changed
	g.mustSucceed(run2)
	if run2.Method != MethodRestic || run2.Stats.Files != 0 || run2.Stats.Skipped != 3 {
		t.Fatalf("unchanged rerun: method %s stats %+v", run2.Method, run2.Stats)
	}

	g.objs.put("a.sql", "alpha dump, second night", t0.Add(24*time.Hour))
	run3 := g.run()
	g.mustSucceed(run3)
	if run3.Stats.Files != 1 || run3.Stats.Skipped != 2 {
		t.Fatalf("incremental: %+v", run3.Stats)
	}
	if run3.Stats.Bytes <= 0 || run3.Stats.Bytes >= 4096 {
		t.Errorf("incremental added %d bytes; want only the changed object's data", run3.Stats.Bytes)
	}
	// Same-day snapshots collapse under retention, except that restic also
	// keeps the oldest weekly/monthly one: first and latest remain.
	if n := len(g.snapshots()); n != 2 {
		t.Fatalf("snapshots = %d, want 2", n)
	}
}

func TestMirrorDeletesAndLastModified(t *testing.T) {
	ctx := context.Background()
	objs := newModObjects()
	objs.put("a", "11111", t0)
	objs.put("b", "22222", t0)
	staging := t.TempDir()
	free := func(string) (uint64, error) { return 1 << 40, nil }
	tree := &S3Tree{Store: objs, UseLastModified: true}

	if _, err := mirrorTo(ctx, tree, staging, filterNone(), false, free); err != nil {
		t.Fatal(err)
	}
	// Same size, newer LastModified: must be fetched again.
	objs.put("a", "99999", t0.Add(time.Hour))
	// b removed at the source.
	_ = objs.Delete(ctx, "b")
	st, err := mirrorTo(ctx, tree, staging, filterNone(), false, free)
	if err != nil {
		t.Fatal(err)
	}
	got := readTree(t, staging)
	if got["a"] != "99999" {
		t.Errorf("same-size overwrite not re-mirrored: %q", got["a"])
	}
	if _, ok := got["b"]; ok || st.Deleted != 1 {
		t.Errorf("deleted object still staged: %v (deleted=%d)", got, st.Deleted)
	}

	// Default S3Tree behaviour (size only) is unchanged: same size = up to date.
	objs.put("a", "88888", t0.Add(2*time.Hour))
	plain := &S3Tree{Store: objs}
	list, _ := plain.List(ctx)
	if !list["a"].ModTime.IsZero() {
		t.Error("default S3Tree reports ModTime")
	}
	if _, err := Native(ctx, plain, &LocalTree{Root: staging}, Options{}); err != nil {
		t.Fatal(err)
	}
	if readTree(t, staging)["a"] != "99999" {
		t.Error("default size-only comparison changed")
	}
}

func TestEmptyBucketGuard(t *testing.T) {
	g := newRig(t, sftptest.Restic(t), nil)
	g.objs.put("a.sql", "alpha", t0)
	g.mustSucceed(g.run())
	before := g.snapshots()

	_ = g.objs.Delete(context.Background(), "a.sql")
	run := g.run()
	if run.State != store.StateFailed || !strings.Contains(run.Error, "empty") {
		t.Fatalf("empty bucket: %s %q", run.State, run.Error)
	}
	if after := g.snapshots(); len(after) != len(before) {
		t.Errorf("snapshots changed: %d -> %d", len(before), len(after))
	}
	if got := readTree(t, filepath.Join(g.r.Offsite.StagingDir, g.job.ID)); got["a.sql"] != "alpha" {
		t.Errorf("staging was wiped: %v", got)
	}

	// allowEmpty overrides.
	g2 := newRig(t, sftptest.Restic(t), map[string]any{"allowEmpty": true})
	g2.mustSucceed(g2.run())
}

// fakeRestic writes a restic stand-in that logs its arguments and answers
// the few subcommands a run uses. extraBackup is shell run inside `backup`.
func fakeRestic(t *testing.T, extraBackup string) (bin, logFile, stateDir string) {
	t.Helper()
	dir := t.TempDir()
	logFile, stateDir = filepath.Join(dir, "calls.log"), filepath.Join(dir, "state")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	script := fmt.Sprintf(`#!/bin/sh
echo "$*" >> %[1]q
case "$1" in
  snapshots)
    if [ -f %[2]q/snap ]; then echo '[{"id":"aaaa1111","time":"2026-12-01T00:00:00Z","paths":["/x"],"hostname":"backup-stack"}]'; else echo '[]'; fi ;;
  backup)
    %[3]s
    touch %[2]q/snap
    echo '{"message_type":"summary","files_new":1,"files_changed":0,"files_unmodified":0,"data_added":10,"snapshot_id":"bbbb"}' ;;
  *) echo '[]' ;;
esac
`, logFile, stateDir, extraBackup)
	bin = filepath.Join(dir, "restic")
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return
}

func TestDiskPreflight(t *testing.T) {
	bin, logFile, _ := fakeRestic(t, "")
	g := newRig(t, bin, nil)
	g.objs.put("big.sql", strings.Repeat("x", 4096), t0)
	g.freeBytes = 1024
	run := g.run()
	if run.State != store.StateFailed || !strings.Contains(run.Error, "free") {
		t.Fatalf("want a clear free-space failure, got %s %q", run.State, run.Error)
	}
	calls, _ := os.ReadFile(logFile)
	for _, l := range strings.Split(string(calls), "\n") {
		if strings.HasPrefix(l, "backup ") {
			t.Errorf("restic backup ran despite no space:\n%s", calls)
		}
	}
}

func TestRateLimitFirstRun(t *testing.T) {
	bin, logFile, _ := fakeRestic(t, "")
	g := newRig(t, bin, map[string]any{"limitUploadKiBps": 500})
	g.objs.put("a", "a", t0)
	g.mustSucceed(g.run())
	g.mustSucceed(g.run())
	var backups []string
	b, _ := os.ReadFile(logFile)
	for _, l := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(l, "backup ") {
			backups = append(backups, l)
		}
	}
	if len(backups) != 2 {
		t.Fatalf("backups: %v", backups)
	}
	if !strings.Contains(backups[0], "--limit-upload 2048") {
		t.Errorf("first run not limited to the default: %s", backups[0])
	}
	if !strings.Contains(backups[1], "--limit-upload 500") {
		t.Errorf("later run does not use limitUploadKiBps: %s", backups[1])
	}
}

func TestProgressExposed(t *testing.T) {
	bin, _, state := fakeRestic(t, fmt.Sprintf(`echo '{"message_type":"status","percent_done":0.4,"total_files":5,"files_done":2,"total_bytes":1000,"bytes_done":400}'
    while [ ! -f %q/go ]; do sleep 0.05; done`, "STATE"))
	// patch the state dir into the script (the format above cannot see it)
	b, _ := os.ReadFile(bin)
	_ = os.WriteFile(bin, bytes.ReplaceAll(b, []byte(`"STATE"`), []byte(fmt.Sprintf("%q", state))), 0o755)
	g := newRig(t, bin, nil)
	g.objs.put("a", "a", t0)
	done := make(chan *store.SyncRun, 1)
	go func() { r, _ := g.r.Run(context.Background(), g.job); done <- r }()
	deadline := time.Now().Add(20 * time.Second)
	var p *offsite.Progress
	for time.Now().Before(deadline) {
		if p = g.r.ProgressFor(g.job.ID); p != nil && p.Percent > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if p == nil || p.Percent != 40 || p.BytesDone != 400 || p.Phase != "backup" || !p.FirstRun {
		t.Fatalf("progress during run: %+v", p)
	}
	if err := os.WriteFile(filepath.Join(state, "go"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	run := <-done
	if run.State != store.StateSucceeded {
		t.Fatalf("%s %s", run.State, run.Error)
	}
	if g.r.ProgressFor(g.job.ID) != nil {
		t.Error("progress still present after the run")
	}
}

func TestRetentionForgetPrune(t *testing.T) {
	restic := sftptest.Restic(t)
	g := newRig(t, restic, nil)
	g.objs.put("a", "alpha", t0)
	g.mustSucceed(g.run())
	staging := filepath.Join(g.r.Offsite.StagingDir, g.job.ID)

	// 30 older daily snapshots (Jan 2026).
	cl := g.client()
	for d := 1; d <= 30; d++ {
		args := cl.BackupArgs(staging, 0)
		args = slices.Insert(args, 1, "--time", fmt.Sprintf("2026-01-%02d 12:00:00", d))
		if res, err := cl.Run(context.Background(), args, nil); err != nil || res.ExitCode != 0 {
			t.Fatalf("seed %d: %v %+v", d, err, res)
		}
	}
	if n := len(g.snapshots()); n != 31 {
		t.Fatalf("seeded %d snapshots", n)
	}
	g.clock.Advance(8 * 24 * time.Hour) // maintenance due
	run := g.run()
	g.mustSucceed(run)
	if run.Method != MethodResticMaint {
		t.Fatalf("method %s", run.Method)
	}
	// 14 daily (Dec 12 + Jan 18..30), the weekly picks Jan 11 and Jan 4, and
	// Jan 1 (restic also keeps the oldest weekly/monthly snapshot).
	kept := map[string]bool{}
	for _, s := range g.snapshots() {
		kept[s.Time.UTC().Format("2006-01-02")] = true
	}
	if len(kept) != 17 || !kept["2026-01-01"] || !kept["2026-12-12"] || !kept["2026-01-30"] || !kept["2026-01-18"] || !kept["2026-01-11"] || !kept["2026-01-04"] || kept["2026-01-17"] || kept["2026-01-02"] {
		t.Errorf("kept %d days: %v", len(kept), sortedKeys(kept))
	}
}

func TestPruneOnlyInMaintenance(t *testing.T) {
	bin, logFile, _ := fakeRestic(t, "")
	g := newRig(t, bin, nil)
	g.objs.put("a", "a", t0)
	g.mustSucceed(g.run()) // first: maintenance
	g.mustSucceed(g.run()) // plain
	var forgets []string
	b, _ := os.ReadFile(logFile)
	for _, l := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(l, "forget ") {
			forgets = append(forgets, l)
		}
	}
	if len(forgets) != 2 || !strings.Contains(forgets[0], "--prune") || strings.Contains(forgets[1], "--prune") {
		t.Errorf("forget calls: %v", forgets)
	}
	for _, f := range forgets {
		if !strings.Contains(f, "--keep-daily 14") || !strings.Contains(f, "--keep-weekly 8") || !strings.Contains(f, "--keep-monthly 12") {
			t.Errorf("retention flags missing: %s", f)
		}
	}
}

func TestWeeklyCheck(t *testing.T) {
	g := newRig(t, sftptest.Restic(t), nil)
	// Incompressible content, so the data pack is unambiguously the largest
	// file (tree packs are tiny and metadata may be served from the cache).
	g.objs.put("a", rnd(t, 8192), t0)
	run1 := g.run()
	g.mustSucceed(run1)
	if run1.Method != MethodResticMaint {
		t.Fatalf("first run method %s", run1.Method)
	}
	g.clock.Advance(24 * time.Hour)
	run2 := g.run()
	g.mustSucceed(run2)
	if run2.Method != MethodRestic {
		t.Fatalf("run <7d later method %s", run2.Method)
	}
	g.clock.Advance(7 * 24 * time.Hour)
	run3 := g.run()
	g.mustSucceed(run3)
	if run3.Method != MethodResticMaint {
		t.Fatalf(">=7d later method %s", run3.Method)
	}

	// Corrupt a data pack: the next maintenance run fails.
	var pack string
	var packSize int64
	_ = filepath.Walk(filepath.Join(g.repo, "data"), func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && info.Size() > packSize {
			pack, packSize = p, info.Size()
		}
		return nil
	})
	if pack == "" || packSize < 4096 {
		t.Fatalf("no data pack found (largest %d bytes)", packSize)
	}
	b, err := os.ReadFile(pack)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)/2] ^= 0xff
	if err := os.Chmod(pack, 0o644); err != nil { // restic writes packs read-only
		t.Fatal(err)
	}
	if err := os.WriteFile(pack, b, 0o644); err != nil {
		t.Fatal(err)
	}
	g.clock.Advance(8 * 24 * time.Hour)
	run4 := g.run()
	if run4.State != store.StateFailed || run4.Method != MethodResticMaint {
		t.Fatalf("corrupt repo: %s %s %q", run4.State, run4.Method, run4.Error)
	}
}

func TestWrongPasswordNoInit(t *testing.T) {
	g := newRig(t, sftptest.Restic(t), nil)
	g.objs.put("a", "a", t0)
	g.mustSucceed(g.run())
	cfgBefore, _ := os.ReadFile(filepath.Join(g.repo, "config"))
	keysBefore, _ := os.ReadDir(filepath.Join(g.repo, "keys"))

	if err := os.WriteFile(g.pwFile, []byte(rnd(t, 16)), 0o600); err != nil {
		t.Fatal(err)
	}
	run := g.run()
	if run.State != store.StateFailed || !strings.Contains(run.Error, "wrong repository password") {
		t.Fatalf("wrong password: %s %q", run.State, run.Error)
	}
	cfgAfter, _ := os.ReadFile(filepath.Join(g.repo, "config"))
	keysAfter, _ := os.ReadDir(filepath.Join(g.repo, "keys"))
	if !bytes.Equal(cfgBefore, cfgAfter) || len(keysBefore) != len(keysAfter) {
		t.Error("repository was modified/re-initialised")
	}
}

func TestSecretsNeverLeak(t *testing.T) {
	restic := sftptest.Restic(t)
	g := newRig(t, restic, nil)
	g.objs.put("a", "a", t0)
	g.mustSucceed(g.run())
	g.job, _ = g.st.GetSyncJob(context.Background(), g.job.ID)
	var runs []*store.SyncRun

	// Failures: wrong password, then an unreachable host.
	good, _ := os.ReadFile(g.pwFile)
	_ = os.WriteFile(g.pwFile, []byte(rnd(t, 16)), 0o600)
	runs = append(runs, g.run())
	_ = os.WriteFile(g.pwFile, good, 0o600)
	g.r.Offsite.SFTPCommand = "/nonexistent/ssh-" + g.password
	runs = append(runs, g.run())

	check := func(where, text string) {
		t.Helper()
		for name, s := range map[string]string{"password": g.password, "key body": g.keyBody} {
			if strings.Contains(text, s) {
				t.Errorf("%s leaked the %s", where, name)
			}
		}
	}
	for i, run := range runs {
		if run.State != store.StateFailed {
			t.Errorf("failure %d: state %s", i, run.State)
		}
		b, _ := json.Marshal(run)
		check(fmt.Sprintf("run %d JSON", i), string(b))
	}
	all, _ := g.st.ListSyncRuns(context.Background(), g.job.ID)
	b, _ := json.Marshal(all)
	check("run list", string(b))
	jb, _ := json.Marshal(g.job)
	check("job JSON", string(jb))
	check("slog", g.logBuf.String())
	if !strings.Contains(g.logBuf.String(), "off-site copy failed") {
		t.Error("no failure log line")
	}
	pj, _ := json.Marshal(offsite.Progress{})
	check("progress", string(pj))
	// The SQLite file (and its WAL) holds neither.
	for _, f := range []string{g.dbPath, g.dbPath + "-wal"} {
		if b, err := os.ReadFile(f); err == nil {
			check(f, string(b))
		}
	}
}

func TestJobKindAndValidateJob(t *testing.T) {
	s3 := json.RawMessage(`{"type":"s3","sink":"primary"}`)
	restic := json.RawMessage(`{"type":"restic","addr":"pi-sf:22","user":"u","path":"/repo"}`)
	if k := JobKind(s3, restic); k != "s3->restic" {
		t.Errorf("kind %s", k)
	}
	if err := ValidateJob(s3, restic); err != nil {
		t.Errorf("s3->restic rejected: %v", err)
	}
	if err := ValidateJob(restic, s3); err == nil {
		t.Error("restic as source accepted")
	}
	for _, src := range []string{`{"type":"dir","path":"/data"}`, `{"type":"ssh","addr":"h","user":"u","path":"/p"}`} {
		if err := ValidateJob(json.RawMessage(src), restic); err == nil {
			t.Errorf("non-s3 source %s accepted", src)
		}
	}
}

func TestResticEndpointValidate(t *testing.T) {
	base := map[string]any{"type": "restic", "addr": "pi-sf:22", "user": "u", "path": "/repo"}
	with := func(k string, v any) json.RawMessage {
		m := map[string]any{}
		for a, b := range base {
			m[a] = b
		}
		m[k] = v
		b, _ := json.Marshal(m)
		return b
	}
	for _, c := range []json.RawMessage{
		with("password", "changeme"), with("passwordEnv", "X"), with("passwordFile", "/etc/pw"),
		with("privateKeyPath", "/k"), with("knownHostsPath", "/k"), with("insecureSkipHostKeyCheck", true),
		with("keepDaily", -1), with("limitUploadKiBps", -1), with("path", "relative"), with("addr", ""), with("user", ""),
	} {
		if _, err := ParseEndpoint(c); err == nil {
			t.Errorf("accepted %s", c)
		}
	}
	e, err := ParseEndpoint(with("keepDaily", 7))
	if err != nil || e.Restic().WithDefaults().KeepWeekly != 8 {
		t.Errorf("good config: %v %+v", err, e)
	}
}

func filterNone() filter.Rules { return nil }
