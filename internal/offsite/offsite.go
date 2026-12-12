// Package offsite drives restic to keep an encrypted, deduplicated,
// retention-managed copy of the lab's backups on a remote host (pi-sf) over
// SFTP. restic encrypts everything on this side, so the remote only ever
// holds ciphertext.
//
// Secrets: the repository password is read by restic from a file
// (--password-file, a mounted Kubernetes Secret) — never passed in argv or
// the environment, never stored in the database, and every message that
// leaves this package goes through Redact.
package offsite

import (
	"errors"
	"fmt"
	"path"
	"regexp"
	"strings"
)

// Defaults for a repository's retention and first-copy rate limit.
const (
	DefaultKeepDaily          = 14
	DefaultKeepWeekly         = 8
	DefaultKeepMonthly        = 12
	DefaultFirstRunLimitKiBps = 2048
	// SnapshotHost is the --host every snapshot is made (and selected) with,
	// so retention is stable whatever the pod's hostname is.
	SnapshotHost = "backup-stack"
	// SnapshotTag marks the snapshots this service makes.
	SnapshotTag = "lab-backups"
	// DefaultCheckSubset is the share of pack data `restic check` re-reads.
	DefaultCheckSubset = "5%"
)

// Config is one off-site repository: where it is and how long to keep
// snapshots. Credentials are deliberately absent — see Auth.
type Config struct {
	// Addr is host[:port] of the SFTP server (port 22 if omitted).
	Addr string
	// User is the SFTP account.
	User string
	// Path is the repository directory as the (chrooted) SFTP server sees it.
	Path string

	KeepDaily, KeepWeekly, KeepMonthly int
	// LimitUploadKiBps caps upload for ordinary runs (0 = unlimited);
	// FirstRunLimitKiBps caps the first full copy (0 = DefaultFirstRunLimitKiBps).
	LimitUploadKiBps, FirstRunLimitKiBps int
}

// Auth is how this process proves itself to the server and the repository:
// file paths only, never the secrets themselves.
type Auth struct {
	PasswordFile   string
	PrivateKeyPath string
	KnownHostsPath string
}

var (
	hostRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9.:_\-\[\]]*$`)
	userRE = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._\-]*$`)
)

// WithDefaults fills the retention and first-run limit defaults.
func (c Config) WithDefaults() Config {
	if c.KeepDaily == 0 {
		c.KeepDaily = DefaultKeepDaily
	}
	if c.KeepWeekly == 0 {
		c.KeepWeekly = DefaultKeepWeekly
	}
	if c.KeepMonthly == 0 {
		c.KeepMonthly = DefaultKeepMonthly
	}
	if c.FirstRunLimitKiBps == 0 {
		c.FirstRunLimitKiBps = DefaultFirstRunLimitKiBps
	}
	return c
}

// Validate checks the config. Host and user are restricted to characters
// that cannot be mistaken for an ssh option or a shell metacharacter.
func (c Config) Validate() error {
	switch {
	case c.Addr == "":
		return errors.New("restic endpoint: addr is required")
	case !hostRE.MatchString(c.Addr):
		return fmt.Errorf("restic endpoint: addr %q is not a host[:port]", c.Addr)
	case c.User == "":
		return errors.New("restic endpoint: user is required")
	case !userRE.MatchString(c.User):
		return fmt.Errorf("restic endpoint: user %q has unsupported characters", c.User)
	case !path.IsAbs(c.Path):
		return fmt.Errorf("restic endpoint: path must be absolute, got %q", c.Path)
	case strings.ContainsAny(c.Path, " \t\n'\"\\"):
		return fmt.Errorf("restic endpoint: path %q has unsupported characters", c.Path)
	}
	for name, v := range map[string]int{
		"keepDaily": c.KeepDaily, "keepWeekly": c.KeepWeekly, "keepMonthly": c.KeepMonthly,
		"limitUploadKiBps": c.LimitUploadKiBps, "firstRunLimitKiBps": c.FirstRunLimitKiBps,
	} {
		if v < 0 {
			return fmt.Errorf("restic endpoint: %s must not be negative", name)
		}
	}
	return nil
}

// Repo is restic's repository string.
func (c Config) Repo() string {
	host := c.Addr
	if i := strings.LastIndex(host, ":"); i > 0 && !strings.HasSuffix(host, "]") {
		host = host[:i] // the port is carried by the ssh command line
	}
	return "sftp:" + c.User + "@" + host + ":" + c.Path
}

// Port is the SSH port ("22" if Addr names none).
func (c Config) Port() string {
	if i := strings.LastIndex(c.Addr, ":"); i > 0 && !strings.HasSuffix(c.Addr, "]") {
		return c.Addr[i+1:]
	}
	return "22"
}
