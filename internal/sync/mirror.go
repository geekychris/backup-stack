package sync

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/geekychris/backup-stack/internal/filter"
	"github.com/geekychris/backup-stack/internal/runstats"
)

// ErrEmptySource is returned when a source lists no files: an empty or
// mis-pointed bucket must not wipe the off-site copy's next snapshot.
var ErrEmptySource = errors.New("source is empty; refusing to mirror it (set allowEmpty on the destination to allow)")

// cachedList serves List from a listing already taken.
type cachedList struct {
	Tree
	list map[string]Entry
}

func (c cachedList) List(context.Context) (map[string]Entry, error) { return c.list, nil }

// mirrorTo makes the local directory staging match src (included files
// only): new and changed files are downloaded, files the source no longer
// has are removed. It refuses an empty source unless allowEmpty, and fails
// before downloading when staging lacks free space for what must be fetched.
// freeFn reports free bytes (injectable). The returned stats count the
// files fetched (Files, Bytes) and kept (Skipped).
func mirrorTo(ctx context.Context, src Tree, staging string, rules filter.Rules, allowEmpty bool, freeFn func(string) (uint64, error)) (runstats.Stats, error) {
	var st runstats.Stats
	list, err := src.List(ctx)
	if err != nil {
		return st, fmt.Errorf("list source: %w", err)
	}
	files := selected(list, rules)
	if len(files) == 0 && !allowEmpty {
		return st, ErrEmptySource
	}
	if err := os.MkdirAll(staging, 0o750); err != nil {
		return st, fmt.Errorf("staging directory: %w", err)
	}
	dst := &LocalTree{Root: staging}
	have, err := dst.List(ctx)
	if err != nil {
		return st, fmt.Errorf("list staging: %w", err)
	}
	var need int64
	for _, rel := range files {
		if d, ok := have[rel]; !ok || !upToDate(list[rel], d) {
			need += list[rel].Size
		}
	}
	// Keep a margin: temp file beside the target, plus restic's own scratch.
	if need > 0 {
		free, err := freeFn(staging)
		if err != nil {
			return st, fmt.Errorf("staging free space: %w", err)
		}
		if margin := uint64(64 << 20); uint64(need)+margin > free {
			return st, fmt.Errorf("staging volume has %d bytes free but %d more are needed (plus margin); enlarge the staging volume", free, need)
		}
	}
	return Native(ctx, cachedList{src, list}, dst, Options{Filters: rules, Delete: true})
}
