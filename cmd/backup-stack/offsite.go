package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"github.com/geekychris/backup-stack/internal/offsite"
	syncpkg "github.com/geekychris/backup-stack/internal/sync"
)

// Environment for the off-site (restic) copy. In Kubernetes the first three
// are files of the mounted backup-stack-offsite Secret; there is no fallback
// to the lab ssh key.
const (
	envResticBin      = "BACKUP_STACK_RESTIC"
	envOffsitePw      = "BACKUP_STACK_OFFSITE_PASSWORD_FILE"
	envOffsiteKey     = "BACKUP_STACK_OFFSITE_KEY"
	envOffsiteHosts   = "BACKUP_STACK_OFFSITE_KNOWN_HOSTS"
	envOffsiteStaging = "BACKUP_STACK_OFFSITE_STAGING"
	envOffsiteCache   = "BACKUP_STACK_OFFSITE_CACHE"
)

// resticBinary is BACKUP_STACK_RESTIC ("off" = none), else restic on PATH.
func resticBinary() string {
	switch v := os.Getenv(envResticBin); v {
	case "off":
		return ""
	case "":
		if p, err := exec.LookPath("restic"); err == nil {
			return p
		}
		return ""
	default:
		return v
	}
}

func offsiteSettings() syncpkg.ResticSettings {
	return syncpkg.ResticSettings{
		PasswordFile:   os.Getenv(envOffsitePw),
		PrivateKeyPath: os.Getenv(envOffsiteKey),
		KnownHostsPath: os.Getenv(envOffsiteHosts),
		StagingDir:     os.Getenv(envOffsiteStaging),
		CacheDir:       os.Getenv(envOffsiteCache),
	}
}

type stringList []string

func (s *stringList) String() string     { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error { *s = append(*s, v); return nil }

// ---- offsite ----

// cmdOffsite lists and restores the off-site copy. It works without the
// database (flags name the repository), so it can be used from any machine
// that has the password file, the key and restic — also when Belmont is gone.
func cmdOffsite(ctx context.Context, args []string) error {
	if len(args) == 0 || (args[0] != "snapshots" && args[0] != "restore") {
		return errors.New("usage: backup-stack offsite <snapshots|restore> [--job ID | --addr H --user U --path P] ...")
	}
	sub := args[0]
	fs := flag.NewFlagSet("offsite "+sub, flag.ExitOnError)
	job := fs.String("job", "", "sync job id whose restic destination to use (reads the database)")
	addr := fs.String("addr", "", "host[:port] of the SFTP server")
	user := fs.String("user", "", "SFTP user")
	repoPath := fs.String("path", "", "repository directory on the server")
	all := fs.Bool("all", false, "snapshots: include other hosts' snapshots")
	snapshot := fs.String("snapshot", "latest", "restore: snapshot id or latest")
	target := fs.String("target", "", "restore: empty directory to restore into")
	var include stringList
	fs.Var(&include, "include", "restore: object key to restore (repeatable; default all)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	var cfg offsite.Config
	if *job != "" {
		st, err := openStore(ctx)
		if err != nil {
			return err
		}
		defer st.Close()
		j, err := st.GetSyncJob(ctx, *job)
		if err != nil {
			return err
		}
		e, err := syncpkg.ParseEndpoint(j.DestConfig)
		if err != nil {
			return err
		}
		if e.Type != syncpkg.TypeRestic {
			return fmt.Errorf("sync job %s is not a restic job", *job)
		}
		cfg = e.Restic()
	} else {
		cfg = offsite.Config{Addr: *addr, User: *user, Path: *repoPath}
	}
	s := offsiteSettings()
	c := &offsite.Client{
		Binary: resticBinary(), Config: cfg.WithDefaults(),
		Auth:     offsite.Auth{PasswordFile: s.PasswordFile, PrivateKeyPath: s.PrivateKeyPath, KnownHostsPath: s.KnownHostsPath},
		CacheDir: s.CacheDir,
	}
	if err := c.Prepare(); err != nil {
		return err
	}
	if sub == "snapshots" {
		snaps, res, err := c.Snapshots(ctx, *all)
		if err != nil {
			return err
		}
		if res.ExitCode != 0 {
			return c.Fail("list snapshots", res)
		}
		return printJSON(snaps)
	}
	if *target == "" {
		return errors.New("offsite restore: --target is required")
	}
	if err := c.Restore(ctx, *snapshot, *target, include); err != nil {
		return err
	}
	b, _ := json.Marshal(map[string]any{"restored": true, "target": *target, "snapshot": *snapshot, "keys": include})
	fmt.Println(string(b))
	return nil
}
