package offsite

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/geekychris/backup-stack/internal/sshconn"
)

// SFTPCommand is the ssh command restic runs to reach the server (restic's
// sftp.command option): batch mode, strict host key checking against the
// pinned known_hosts, only the one key, no ssh config or agent.
func SFTPCommand(c Config, a Auth) (string, error) {
	if a.PrivateKeyPath == "" || a.KnownHostsPath == "" {
		return "", fmt.Errorf("off-site: private key and known_hosts paths are required (no fallback to the lab ssh key)")
	}
	host := c.Addr
	if i := strings.LastIndex(host, ":"); i > 0 && !strings.HasSuffix(host, "]") {
		host = host[:i]
	}
	conn := sshconn.Config{
		Addr: c.Addr, User: c.User, Path: c.Path,
		PrivateKeyPath: a.PrivateKeyPath, KnownHostsPath: a.KnownHostsPath,
	}.WithDefaults()
	return conn.RsyncShell() +
		" -F /dev/null -o IdentityAgent=none -o ServerAliveInterval=30 -o ServerAliveCountMax=6 " +
		c.User + "@" + host + " -s sftp", nil
}

// global is the argument prefix every restic call shares.
func (c *Client) global() []string {
	args := []string{"--repo", c.Config.Repo(), "--password-file", c.Auth.PasswordFile}
	if c.sftpCmd != "" {
		args = append(args, "-o", "sftp.command="+c.sftpCmd)
	}
	return args
}

// ProbeArgs reads the repository config: exit 0 = exists and the password
// is right, 10 = no repository, 12 = wrong password.
func (c *Client) ProbeArgs() []string {
	return append([]string{"cat", "config"}, c.global()...)
}

// InitArgs creates the repository.
func (c *Client) InitArgs() []string { return append([]string{"init"}, c.global()...) }

// SnapshotsArgs lists this service's snapshots.
func (c *Client) SnapshotsArgs(all bool) []string {
	a := []string{"snapshots", "--json"}
	if !all {
		a = append(a, "--host", SnapshotHost)
	}
	return append(a, c.global()...)
}

// UnlockArgs removes stale locks (a killed pod's).
func (c *Client) UnlockArgs() []string { return append([]string{"unlock"}, c.global()...) }

// BackupArgs backs up dir. limitKiBps > 0 adds --limit-upload.
func (c *Client) BackupArgs(dir string, limitKiBps int) []string {
	a := []string{"backup", "--json", "--host", SnapshotHost, "--tag", SnapshotTag}
	if limitKiBps > 0 {
		a = append(a, "--limit-upload", strconv.Itoa(limitKiBps))
	}
	a = append(a, c.global()...)
	return append(a, "--", dir)
}

// ForgetArgs applies the retention policy; prune only in a maintenance run.
func (c *Client) ForgetArgs(prune bool) []string {
	cfg := c.Config.WithDefaults()
	a := []string{"forget", "--json", "--host", SnapshotHost,
		"--keep-daily", strconv.Itoa(cfg.KeepDaily),
		"--keep-weekly", strconv.Itoa(cfg.KeepWeekly),
		"--keep-monthly", strconv.Itoa(cfg.KeepMonthly)}
	if prune {
		a = append(a, "--prune")
	}
	return append(a, c.global()...)
}

// CheckArgs verifies repository structure and re-reads subset of the data.
func (c *Client) CheckArgs() []string {
	subset := c.CheckSubset
	if subset == "" {
		subset = DefaultCheckSubset
	}
	return append([]string{"check", "--read-data-subset=" + subset}, c.global()...)
}

// RestoreArgs restores snapshotSpec ("latest", an id, or "id:/subfolder")
// into target, only paths matching include (all if empty).
func (c *Client) RestoreArgs(snapshotSpec, target string, include []string) []string {
	a := []string{"restore", snapshotSpec, "--target", target}
	for _, p := range include {
		a = append(a, "--include", p)
	}
	return append(a, c.global()...)
}
