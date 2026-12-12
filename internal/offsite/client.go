package offsite

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

// Client runs restic against one repository.
type Client struct {
	// Binary is the restic executable.
	Binary string
	Config Config
	Auth   Auth
	// SFTPCommand overrides the ssh command (tests run an in-process SFTP
	// server); empty = built from Config and Auth.
	SFTPCommand string
	// CacheDir is restic's cache directory (the root filesystem is read-only
	// in the pod); empty = restic's default.
	CacheDir string
	// CheckSubset overrides DefaultCheckSubset.
	CheckSubset string

	sftpCmd string
	secrets []string
}

// Result is one restic invocation's outcome.
type Result struct {
	ExitCode int
	// Stderr is the redacted, bounded tail of restic's stderr.
	Stderr string
	// Errors are redacted messages from --json error lines.
	Errors []string
	// Out is the redacted tail of stdout (for commands without --json).
	Out string
}

// Kind classifies the exit code.
func (r Result) Kind() ExitKind { return Classify(r.ExitCode) }

// Prepare validates the config, reads the secret material that must never
// be shown (for redaction) and builds the sftp command. Call it once before
// use.
func (c *Client) Prepare() error {
	if c.Binary == "" {
		return errors.New("off-site: restic binary not configured (BACKUP_STACK_RESTIC)")
	}
	if err := c.Config.Validate(); err != nil {
		return err
	}
	if c.Auth.PasswordFile == "" {
		return errors.New("off-site: repository password file not configured (BACKUP_STACK_OFFSITE_PASSWORD_FILE)")
	}
	c.secrets = []string{c.Auth.PasswordFile, c.Auth.PrivateKeyPath, c.Auth.KnownHostsPath}
	for _, f := range []string{c.Auth.PasswordFile, c.Auth.PrivateKeyPath} {
		if f == "" {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			return fmt.Errorf("off-site: read %s: %w", Redact(f, nil), errors.Unwrap(err))
		}
		c.secrets = append(c.secrets, string(b))
		for _, line := range strings.Split(string(b), "\n") {
			c.secrets = append(c.secrets, line)
		}
	}
	if c.SFTPCommand != "" {
		c.sftpCmd = c.SFTPCommand
		return nil
	}
	cmd, err := SFTPCommand(c.Config, c.Auth)
	if err != nil {
		return err
	}
	c.sftpCmd = cmd
	return nil
}

// Redact hides this client's secrets in s.
func (c *Client) Redact(s string) string { return Redact(s, c.secrets) }

// Run executes restic with args, handing each stdout line to onLine (may be
// nil). It returns an error only when restic could not be run or ctx ended;
// a non-zero exit is reported in Result.
func (c *Client) Run(ctx context.Context, args []string, onLine func([]byte)) (Result, error) {
	cmd := exec.CommandContext(ctx, c.Binary, args...)
	cmd.Env = c.env()
	// restic cleans up its locks on SIGINT; give it time to.
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGINT) }
	cmd.WaitDelay = 60 * time.Second
	stderr := &tailBuffer{max: 8 << 10}
	cmd.Stderr = stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		return Result{}, err
	}
	if err := cmd.Start(); err != nil {
		return Result{}, fmt.Errorf("off-site: start restic: %w", errors.Unwrap(err))
	}
	var res Result
	outTail := &tailBuffer{max: 4 << 10}
	sc := bufio.NewScanner(out)
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	for sc.Scan() {
		line := sc.Bytes()
		outTail.Write(append(append([]byte{}, line...), '\n'))
		if onLine != nil {
			onLine(line)
		}
		if l := ParseLine(line); l.Kind == "error" && len(res.Errors) < 10 {
			res.Errors = append(res.Errors, c.Redact(l.Error))
		}
	}
	_, _ = io.Copy(io.Discard, out)
	werr := cmd.Wait()
	res.Stderr = c.Redact(strings.TrimSpace(stderr.String()))
	res.Out = c.Redact(strings.TrimSpace(outTail.String()))
	if ctx.Err() != nil {
		return res, ctx.Err()
	}
	var ee *exec.ExitError
	switch {
	case werr == nil:
	case errors.As(werr, &ee):
		res.ExitCode = ee.ExitCode()
	default:
		return res, fmt.Errorf("off-site: restic: %s", c.Redact(werr.Error()))
	}
	return res, nil
}

// env is a minimal environment: no password, no cloud credentials.
func (c *Client) env() []string {
	env := []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "LANG=C"}
	if t := os.Getenv("TMPDIR"); t != "" {
		env = append(env, "TMPDIR="+t)
	}
	if c.CacheDir != "" {
		env = append(env, "RESTIC_CACHE_DIR="+c.CacheDir)
	}
	return env
}

// Fail turns a failed Result into an error (redacted, bounded).
func (c *Client) Fail(what string, r Result) error {
	msg := what + ": " + r.Kind().Describe() + fmt.Sprintf(" (exit %d)", r.ExitCode)
	detail := r.Stderr
	if detail == "" && len(r.Errors) > 0 {
		detail = strings.Join(r.Errors, "; ")
	}
	if detail == "" {
		detail = r.Out
	}
	if detail != "" {
		msg += ": " + lastLines(detail, 3)
	}
	return errors.New(c.Redact(msg))
}

func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, " | ")
}

// Snapshot is one entry of `restic snapshots --json`.
type Snapshot struct {
	ID       string    `json:"id"`
	ShortID  string    `json:"short_id"`
	Time     time.Time `json:"time"`
	Paths    []string  `json:"paths"`
	Hostname string    `json:"hostname"`
	Tags     []string  `json:"tags"`
}

// Snapshots lists snapshots (this service's, unless all). A repository
// that does not exist is reported as ExitNoRepo in the Result with no error.
func (c *Client) Snapshots(ctx context.Context, all bool) ([]Snapshot, Result, error) {
	var buf bytes.Buffer
	res, err := c.Run(ctx, c.SnapshotsArgs(all), func(l []byte) { buf.Write(l); buf.WriteByte('\n') })
	if err != nil || res.ExitCode != 0 {
		return nil, res, err
	}
	var snaps []Snapshot
	if err := json.Unmarshal(buf.Bytes(), &snaps); err != nil {
		return nil, res, fmt.Errorf("off-site: parse snapshots: %w", err)
	}
	return snaps, res, nil
}

// Restore restores snapshot ("latest" or an id) into the empty or missing
// directory target, only the given keys (paths relative to the copied
// bucket root; all if none). It refuses a non-empty target so a restore can
// never overwrite live data.
func (c *Client) Restore(ctx context.Context, snapshot, target string, keys []string) error {
	if snapshot == "" {
		snapshot = "latest"
	}
	if entries, err := os.ReadDir(target); err == nil && len(entries) > 0 {
		return fmt.Errorf("off-site: restore target %s is not empty", target)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	snaps, res, err := c.Snapshots(ctx, false)
	if err != nil {
		return err
	}
	if res.ExitCode != 0 {
		return c.Fail("list snapshots", res)
	}
	var pick *Snapshot
	for i := range snaps {
		s := &snaps[i]
		if snapshot == "latest" {
			if pick == nil || s.Time.After(pick.Time) {
				pick = s
			}
		} else if s.ID == snapshot || strings.HasPrefix(s.ID, snapshot) {
			pick = s
		}
	}
	if pick == nil || len(pick.Paths) == 0 {
		return fmt.Errorf("off-site: snapshot %q not found", snapshot)
	}
	var include []string
	for _, k := range keys {
		include = append(include, "/"+strings.TrimPrefix(k, "/"))
	}
	spec := pick.ID + ":" + pick.Paths[0]
	res, err = c.Run(ctx, c.RestoreArgs(spec, target, include), nil)
	if err != nil {
		return err
	}
	if res.ExitCode != 0 {
		return c.Fail("restore", res)
	}
	return nil
}

// tailBuffer keeps the last max bytes written.
type tailBuffer struct {
	max int
	buf []byte
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.buf = append(t.buf, p...)
	if len(t.buf) > t.max {
		t.buf = t.buf[len(t.buf)-t.max:]
	}
	return len(p), nil
}

func (t *tailBuffer) String() string { return string(t.buf) }
