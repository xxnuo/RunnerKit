package github

import (
	"strings"
	"sync"
	"time"
)

// JobMatchesRunner matches GitHub Actions self-hosted runner label semantics:
// - jobLabels must be non-empty and include "self-hosted" so GitHub-hosted jobs are never hijacked.
// - every requested label must exist in runnerLabels (case-insensitive).
func JobMatchesRunner(jobLabels, runnerLabels []string) bool {
	if len(jobLabels) == 0 {
		return false
	}
	hasSelfHosted := false
	for _, l := range jobLabels {
		if strings.EqualFold(strings.TrimSpace(l), "self-hosted") {
			hasSelfHosted = true
			break
		}
	}
	if !hasSelfHosted {
		return false
	}
	provided := make(map[string]struct{}, len(runnerLabels))
	for _, l := range runnerLabels {
		provided[strings.ToLower(strings.TrimSpace(l))] = struct{}{}
	}
	for _, req := range jobLabels {
		if _, ok := provided[strings.ToLower(strings.TrimSpace(req))]; !ok {
			return false
		}
	}
	return true
}

type DedupeTracker struct {
	mu       sync.Mutex
	active   map[int64]struct{}
	recent   map[int64]time.Time
	cooldown time.Duration
}

func NewDedupeTracker(cooldown time.Duration) *DedupeTracker {
	return &DedupeTracker{
		active:   make(map[int64]struct{}),
		recent:   make(map[int64]time.Time),
		cooldown: cooldown,
	}
}

func (d *DedupeTracker) TryClaim(jobID int64) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	for id, ts := range d.recent {
		if now.Sub(ts) >= d.cooldown {
			delete(d.recent, id)
		}
	}
	if _, ok := d.active[jobID]; ok {
		return false
	}
	if _, ok := d.recent[jobID]; ok {
		return false
	}
	d.active[jobID] = struct{}{}
	return true
}

func (d *DedupeTracker) Finish(jobID int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.active, jobID)
	d.recent[jobID] = time.Now()
}
