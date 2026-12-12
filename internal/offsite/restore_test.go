package offsite

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/geekychris/backup-stack/internal/offsite/sftptest"
)

func TestRestoreSFTP(t *testing.T) {
	restic := sftptest.Restic(t)
	ctx := context.Background()
	dir := t.TempDir()
	pw := filepath.Join(dir, "password")
	if err := os.WriteFile(pw, []byte(randHex(t)), 0o600); err != nil {
		t.Fatal(err)
	}
	c := &Client{
		Binary: restic, Config: Config{Addr: "pi-sf.example", User: "backup-offsite", Path: filepath.Join(dir, "repo")},
		Auth: Auth{PasswordFile: pw}, SFTPCommand: sftptest.Command(t), CacheDir: filepath.Join(dir, "cache"),
	}
	if err := c.Prepare(); err != nil {
		t.Fatal(err)
	}
	run := func(args []string) {
		t.Helper()
		if res, err := c.Run(ctx, args, nil); err != nil || res.ExitCode != 0 {
			t.Fatalf("restic %s: %v %+v", args[0], err, res)
		}
	}
	src := filepath.Join(dir, "src")
	write := func(rel, content string) {
		p := filepath.Join(src, rel)
		_ = os.MkdirAll(filepath.Dir(p), 0o755)
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	run(c.InitArgs())
	write("db/app.sql", "dump v1 "+randHex(t))
	write("db/other.sql", "other")
	run(c.BackupArgs(src, 0))
	snaps, _, _ := c.Snapshots(ctx, false)
	first := snaps[0].ID
	write("db/app.sql", "dump v2 "+randHex(t))
	run(c.BackupArgs(src, 0))

	want2, _ := os.ReadFile(filepath.Join(src, "db/app.sql"))
	latest := filepath.Join(dir, "r-latest")
	if err := c.Restore(ctx, "latest", latest, []string{"db/app.sql"}); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(latest, "db/app.sql"))
	if err != nil || string(got) != string(want2) {
		t.Fatalf("latest restore: %v %q", err, got)
	}
	if _, err := os.Stat(filepath.Join(latest, "db/other.sql")); err == nil {
		t.Error("--include restored more than asked")
	}

	byID := filepath.Join(dir, "r-id")
	if err := c.Restore(ctx, first, byID, []string{"db/app.sql"}); err != nil {
		t.Fatal(err)
	}
	got, _ = os.ReadFile(filepath.Join(byID, "db/app.sql"))
	if !strings.HasPrefix(string(got), "dump v1 ") {
		t.Errorf("explicit snapshot restored %q", got)
	}

	// A non-empty destination is refused and left untouched.
	if err := c.Restore(ctx, "latest", latest, nil); err == nil || !strings.Contains(err.Error(), "not empty") {
		t.Errorf("non-empty destination: %v", err)
	}
	if err := c.Restore(ctx, "nosuchsnap", filepath.Join(dir, "r-none"), nil); err == nil {
		t.Error("unknown snapshot accepted")
	}
}
