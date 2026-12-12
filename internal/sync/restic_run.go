package sync

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/geekychris/backup-stack/internal/offsite"
	"github.com/geekychris/backup-stack/internal/runstats"
	"github.com/geekychris/backup-stack/internal/store"
)

// DefaultMaintenanceEvery is how often a restic job prunes and checks.
const DefaultMaintenanceEvery = 7 * 24 * time.Hour

// ResticSettings are what restic jobs need from the deployment (the
// BACKUP_STACK_OFFSITE_* environment, in the pod): file paths of the mounted
// Secret — never the secrets — and local scratch space.
type ResticSettings struct {
	PasswordFile   string
	PrivateKeyPath string
	KnownHostsPath string
	// StagingDir is a persistent volume the bucket is mirrored into before
	// each backup (one subdirectory per job).
	StagingDir string
	// CacheDir is restic's cache.
	CacheDir string

	// SFTPCommand overrides the ssh command (tests).
	SFTPCommand string
	// CheckSubset overrides offsite.DefaultCheckSubset.
	CheckSubset string
	// MaintenanceEvery overrides DefaultMaintenanceEvery.
	MaintenanceEvery time.Duration
	// FreeBytes overrides the staging free-space probe (tests).
	FreeBytes func(dir string) (uint64, error)
}

// runRestic copies the source bucket into the staging directory and backs
// that up to the restic repository: init only if the repository is missing,
// backup (rate-limited while the repository is empty), forget every run,
// and once a week prune and check.
func (r *Runner) runRestic(ctx context.Context, j *store.SyncJob, srcEP, dstEP Endpoint, src Tree) (method string, st runstats.Stats, err error) {
	method = MethodRestic
	cl := &offsite.Client{
		Binary: r.ResticPath, Config: dstEP.Restic().WithDefaults(),
		Auth: offsite.Auth{
			PasswordFile: r.Offsite.PasswordFile, PrivateKeyPath: r.Offsite.PrivateKeyPath,
			KnownHostsPath: r.Offsite.KnownHostsPath,
		},
		SFTPCommand: r.Offsite.SFTPCommand, CacheDir: r.Offsite.CacheDir, CheckSubset: r.Offsite.CheckSubset,
	}
	if err = cl.Prepare(); err != nil {
		return method, st, err
	}
	defer func() {
		r.Progress.Clear(j.ID)
		if err != nil {
			err = errors.New(cl.Redact(err.Error()))
			r.logger().Error("backup-stack: off-site copy failed", "job", j.ID, "err", err)
		}
	}()
	if r.Offsite.StagingDir == "" {
		return method, st, errors.New("off-site: staging directory not configured (BACKUP_STACK_OFFSITE_STAGING)")
	}

	// Reach the repository first: fail fast on a wrong password or an
	// unreachable host before downloading anything.
	snaps, res, err := cl.Snapshots(ctx, false)
	if err != nil {
		return method, st, err
	}
	switch res.Kind() {
	case offsite.ExitOK:
	case offsite.ExitNoRepo:
		// Only a missing repository is initialised — never on a wrong
		// password, which would create a second repository beside the first.
		ires, err := cl.Run(ctx, cl.InitArgs(), nil)
		if err != nil {
			return method, st, err
		}
		if ires.ExitCode != 0 {
			return method, st, cl.Fail("init repository", ires)
		}
		snaps = nil
	default:
		return method, st, cl.Fail("open repository", res)
	}
	firstRun := len(snaps) == 0
	// A killed pod can leave a stale lock behind.
	_, _ = cl.Run(ctx, cl.UnlockArgs(), nil)

	// Mirror the bucket into staging.
	r.Progress.Set(j.ID, offsite.Progress{Phase: "mirror", FirstRun: firstRun})
	if t, ok := src.(*S3Tree); ok {
		t.UseLastModified = true
	}
	free := r.Offsite.FreeBytes
	if free == nil {
		free = freeBytes
	}
	staging := filepath.Join(r.Offsite.StagingDir, j.ID)
	mst, err := mirrorTo(ctx, src, staging, j.Filters, dstEP.AllowEmpty, free)
	if err != nil {
		return method, mst, err
	}
	if mst.Errors > 0 {
		return method, mst, fmt.Errorf("mirror to staging failed, nothing backed up: %s", mst.Summary())
	}

	// Back up.
	limit := cl.Config.LimitUploadKiBps
	if firstRun {
		limit = cl.Config.FirstRunLimitKiBps
	}
	var sum *offsite.Summary
	bres, err := cl.Run(ctx, cl.BackupArgs(staging, limit), func(line []byte) {
		switch l := offsite.ParseLine(line); l.Kind {
		case "status":
			l.Progress.FirstRun = firstRun
			r.Progress.Set(j.ID, *l.Progress)
		case "summary":
			sum = l.Summary
		}
	})
	st = runstats.Stats{Deleted: mst.Deleted}
	if sum != nil {
		st.Files = sum.FilesNew + sum.FilesChanged
		st.Skipped = sum.FilesUnmodified
		st.Bytes = sum.DataAdded
	}
	if err != nil {
		return method, st, err
	}
	switch bres.Kind() {
	case offsite.ExitOK:
	case offsite.ExitIncomplete:
		for _, m := range bres.Errors {
			st.AddErrorMsg(m)
		}
		if st.Errors == 0 {
			st.AddErrorMsg(cl.Fail("backup", bres).Error())
		}
		return method, st, nil // run is failed by its error count; the snapshot exists
	default:
		return method, st, cl.Fail("backup", bres)
	}

	// Retention every run; prune and check weekly.
	maint := r.maintenanceDue(ctx, j.ID)
	if maint {
		method = MethodResticMaint
	}
	r.Progress.Set(j.ID, offsite.Progress{Phase: "forget", Percent: 100, FirstRun: firstRun})
	fres, err := cl.Run(ctx, cl.ForgetArgs(maint), nil)
	if err != nil {
		return method, st, err
	}
	if fres.ExitCode != 0 {
		return method, st, cl.Fail("apply retention", fres)
	}
	if maint {
		r.Progress.Set(j.ID, offsite.Progress{Phase: "check", Percent: 100})
		cres, err := cl.Run(ctx, cl.CheckArgs(), nil)
		if err != nil {
			return method, st, err
		}
		if cres.ExitCode != 0 {
			return method, st, cl.Fail("repository check", cres)
		}
	}
	return method, st, nil
}

// maintenanceDue reports whether the last successful maintenance run of the
// job is older than the interval (or there is none). The record of when it
// last happened is the run history itself, so no schema is needed.
func (r *Runner) maintenanceDue(ctx context.Context, jobID string) bool {
	every := r.Offsite.MaintenanceEvery
	if every <= 0 {
		every = DefaultMaintenanceEvery
	}
	runs, err := r.Store.ListSyncRuns(ctx, jobID)
	if err != nil {
		return true
	}
	for _, run := range runs {
		if run.Method == MethodResticMaint && run.State == store.StateSucceeded && run.FinishedAt != nil {
			return r.now().Sub(*run.FinishedAt) >= every
		}
	}
	return true
}
