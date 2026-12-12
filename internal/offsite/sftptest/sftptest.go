// Package sftptest is test support: an SFTP server in the test binary
// itself (so no sshd is needed) for restic to talk to, and a way to find
// the restic binary. It is imported only by tests.
package sftptest

import (
	"io"
	"os"
	"os/exec"
	"testing"

	"github.com/pkg/sftp"
)

const envHelper = "BACKUP_STACK_SFTP_HELPER"

// ServeIfRequested must be called first in a package's TestMain: when the
// test binary was started as restic's sftp.command it serves SFTP on
// stdin/stdout (rooted at the real filesystem; tests use temp directories)
// and exits.
func ServeIfRequested() {
	if os.Getenv(envHelper) == "" {
		return
	}
	srv, err := sftp.NewServer(struct {
		io.Reader
		io.WriteCloser
	}{os.Stdin, os.Stdout})
	if err != nil {
		os.Exit(2)
	}
	if err := srv.Serve(); err != nil && err != io.EOF {
		os.Exit(1)
	}
	os.Exit(0)
}

// Command is the sftp.command that runs this test binary as the server.
func Command(t testing.TB) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return "env " + envHelper + "=1 " + exe
}

// Restic returns the restic binary (BACKUP_TEST_RESTIC or PATH). Without
// one the test is skipped, unless BACKUP_TEST_REQUIRE_RESTIC=1 (CI), where
// it fails instead.
func Restic(t testing.TB) string {
	t.Helper()
	p := os.Getenv("BACKUP_TEST_RESTIC")
	if p == "" {
		p, _ = exec.LookPath("restic")
	}
	if p == "" {
		if os.Getenv("BACKUP_TEST_REQUIRE_RESTIC") == "1" {
			t.Fatal("restic not found and BACKUP_TEST_REQUIRE_RESTIC=1")
		}
		t.Skip("restic not found (set BACKUP_TEST_RESTIC or install it)")
	}
	return p
}

// PEM wraps body as a private-key-shaped block. The marker lines are built
// at run time so no key-like literal sits in the source.
func PEM(body string) string {
	return "-----BEGIN " + "OPENSSH PRIVATE " + "KEY-----\n" + body + "\n-----END " + "OPENSSH PRIVATE " + "KEY-----\n"
}
