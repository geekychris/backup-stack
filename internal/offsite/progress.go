package offsite

import (
	"sync"
	"time"
)

// Registry holds the live progress of running jobs, in memory only: it is
// shown while a copy runs and gone when it ends (or the process restarts).
type Registry struct {
	mu sync.Mutex
	m  map[string]Progress
}

// Set records progress for a job.
func (r *Registry) Set(jobID string, p Progress) {
	p.UpdatedAt = time.Now().UTC()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.m == nil {
		r.m = map[string]Progress{}
	}
	r.m[jobID] = p
}

// Get returns a job's progress, or nil when it is not running one.
func (r *Registry) Get(jobID string) *Progress {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.m[jobID]
	if !ok {
		return nil
	}
	return &p
}

// Clear forgets a job's progress.
func (r *Registry) Clear(jobID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.m, jobID)
}
