package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/geekychris/backup-stack/internal/offsite"
	"github.com/geekychris/backup-stack/internal/store"
)

// progressRunner is a SyncRunner that reports canned progress.
type progressRunner struct{ p *offsite.Progress }

func (progressRunner) Run(context.Context, *store.SyncJob) (*store.SyncRun, error) { return nil, nil }
func (r progressRunner) ProgressFor(string) *offsite.Progress                      { return r.p }

func TestResticSyncJobAPI(t *testing.T) {
	s := newTestServer(t)
	sentinel := make([]byte, 16)
	_, _ = rand.Read(sentinel)
	secret := hex.EncodeToString(sentinel)

	// Inline credentials are refused, and not echoed back.
	rec := doJSON(t, s, http.MethodPost, "/v1/sync-jobs", testToken, map[string]any{
		"name": "bad", "sourceConfig": map[string]any{"type": "s3", "bucket": "lab-backups"},
		"destConfig": map[string]any{"type": "restic", "addr": "pi-sf:22", "user": "u", "path": "/repo", "password": secret},
	})
	if rec.Code != http.StatusBadRequest || strings.Contains(rec.Body.String(), secret) {
		t.Fatalf("inline password: %d %s", rec.Code, rec.Body)
	}

	rec = doJSON(t, s, http.MethodPost, "/v1/sync-jobs", testToken, map[string]any{
		"name": "offsite", "schedule": "0 2 * * *",
		"sourceConfig": map[string]any{"type": "s3", "bucket": "lab-backups"},
		"destConfig":   map[string]any{"type": "restic", "addr": "pi-sf:22", "user": "backup-offsite", "path": "/repo"},
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", rec.Code, rec.Body)
	}
	var v struct {
		ID, Kind, To string
		Progress     *offsite.Progress
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &v)
	if v.Kind != "s3->restic" || !strings.HasPrefix(v.To, "restic:backup-offsite@pi-sf") || v.Progress != nil {
		t.Errorf("view: %+v", v)
	}

	// While a run reports progress the job views carry it.
	s.d.Sync = progressRunner{&offsite.Progress{Phase: "backup", Percent: 42, FirstRun: true}}
	for _, path := range []string{"/v1/sync-jobs/" + v.ID, "/v1/sync-jobs"} {
		rec = doJSON(t, s, http.MethodGet, path, testToken, nil)
		if !strings.Contains(rec.Body.String(), `"percent":42`) {
			t.Errorf("%s lacks progress: %s", path, rec.Body)
		}
	}
	s.d.Sync = progressRunner{}
	rec = doJSON(t, s, http.MethodGet, "/v1/sync-jobs/"+v.ID, testToken, nil)
	if strings.Contains(rec.Body.String(), "progress") {
		t.Errorf("progress present when idle: %s", rec.Body)
	}
}
