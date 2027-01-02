package fancysauce

import (
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Different endpoints must never race to claim each other's directory.
func (q *factoryQueue) ownerPrefix() string { return ".client-" + key(q.endpoint) + "-" }

const recoveryWarning = "factory outbox cannot track open steps, automatic closure unavailable"

type openStep struct {
	Endpoint string    `json:"endpoint"`
	Start    Event     `json:"start"`
	LaunchID string    `json:"launchId"`
	Activity time.Time `json:"activity"`
}

const scanInterval = 15 * time.Second

// The delivery loop exits when idle and can spend minutes backing off.
// A one-shot timer lets an idle replacement recover a neighbor independently.
// Count the scan as a user of our directory until all renames are finished.
func (q *factoryQueue) rescan() {
	q.mu.Lock()
	if q.client.closed.Load() {
		q.mu.Unlock()
		return
	}
	q.steps++
	paused := q.paused != nil
	running := slices.Collect(maps.Values(q.attempts))
	q.mu.Unlock()
	defer q.endStep()

	for _, p := range running {
		p.refresh()
	}
	if !paused {
		q.scanOutbox(false)
	}

	q.mu.Lock()
	if !q.client.closed.Load() {
		q.scanTimer.Reset(scanInterval)
	}
	q.mu.Unlock()
}

func (q *factoryQueue) openOwner() {
	// A concurrent Init may reclaim an empty directory before we lock it.
	for range 3 {
		dir, err := os.MkdirTemp(q.dir, q.ownerPrefix())
		if err != nil {
			break
		}
		q.owner, err = lockOwner(dir)
		if q.owner != nil {
			return
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			_ = os.Remove(dir)
			break
		}
	}
	q.warn(recoveryWarning)
}

// Keep the lock through a late final write, even after Shutdown has returned.
func (q *factoryQueue) beginStep() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.client.closed.Load() {
		return false
	}
	q.steps++
	return true
}

func (q *factoryQueue) endStep() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.steps--
	q.releaseOwner()
}

// Called under q.mu. Remove only empty directories. Pending deliveries
// remain in the unlocked directory for the next Init.
func (q *factoryQueue) releaseOwner() {
	if q.stopped && q.steps == 0 && q.owner != nil {
		for _, path := range q.retryRemoval {
			_ = os.Remove(path)
		}
		q.retryRemoval = nil
		_ = os.Remove(q.owner.Name())
		unlockOwner(q.owner)
	}
}

func (p *stepProgress) track() {
	q := p.q
	if q.owner == nil {
		return
	}
	start := p.start
	open := openStep{q.endpoint, start, p.launchID, time.Now().UTC()}
	path := filepath.Join(q.owner.Name(), "open-"+p.event("finish", start.Observation).EventKey+".json")
	if err := writeOutbox(path, open); err != nil {
		q.fail(errOutboxWrite)
		return
	}
	p.open = path
}

// A recovered step ends at its last saved activity, and an agent can work
// for a long time after it reported its session. The record of the last
// refresh stays valid if a write fails.
func (p *stepProgress) refresh() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.done && p.open != "" {
		_ = writeOutbox(p.open, openStep{p.q.endpoint, p.start, p.launchID, time.Now().UTC()})
	}
}

func removeOpen(open string) error {
	if open != "" {
		if err := os.Remove(open); err != nil && !errors.Is(err, os.ErrNotExist) {
			return errors.New("fancysauce: cannot retire factory open step")
		}
	}
	return nil
}

func (q *factoryQueue) retire(open string) {
	if err := removeOpen(open); err != nil {
		q.fail(err)
	}
}

func finalPath(open string) string {
	return filepath.Join(filepath.Dir(open), "factory-"+strings.TrimPrefix(filepath.Base(open), "open-"))
}

func (q *factoryQueue) recoverOwner(dir string, claim func(string)) {
	lock, err := lockOwner(dir)
	if lock == nil {
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			q.warn(recoveryWarning)
		}
		return
	}
	defer unlockOwner(lock)
	if !privateDir(dir) {
		q.warn(recoveryWarning)
		return
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		q.warn(recoveryWarning)
		return
	}
	// Never move a final batch out from under its open record. A crash
	// anywhere in this pass leaves the same decision for the next owner.
	for _, entry := range entries {
		if q.client.closed.Load() {
			return
		}
		name := entry.Name()
		if !entry.Type().IsRegular() {
			continue
		}
		path := filepath.Join(dir, name)
		switch {
		case strings.HasPrefix(name, "open-") && strings.HasSuffix(name, ".json"):
			q.closeAbandoned(path)
		case strings.HasPrefix(name, ".pending-"):
			_ = os.Remove(path)
		}
	}
	entries, err = os.ReadDir(dir)
	if err != nil {
		q.warn(recoveryWarning)
		return
	}
	for _, entry := range entries {
		if q.client.closed.Load() {
			return
		}
		name := entry.Name()
		if entry.Type().IsRegular() && isBatch(name) {
			open := filepath.Join(dir, "open-"+strings.TrimPrefix(name, "factory-"))
			if _, err := os.Lstat(open); errors.Is(err, os.ErrNotExist) {
				claim(filepath.Join(dir, name))
			}
		}
	}
	_ = os.Remove(dir)
}

func matchesOpen(path string, end Event) bool {
	if filepath.Base(path) == "open-"+end.EventKey+".json" {
		return true
	}
	// A watchdog can supply its own launch ID or omit it. Preserve the
	// observation's normal replay key and match the original attempt.
	data, err := os.ReadFile(path)
	var open openStep
	return err == nil && json.Unmarshal(data, &open) == nil &&
		observationKey(open.Start.Scope, open.Start.Observation, "finish") == observationKey(end.Scope, end.Observation, "finish")
}

func (q *factoryQueue) closeAbandoned(path string) {
	final := finalPath(path)
	if info, err := os.Lstat(final); err == nil {
		// A stored final wins even if the open record itself is damaged.
		var saved outboxFile
		if info.Mode().IsRegular() {
			data, err := os.ReadFile(final)
			if err == nil && json.Unmarshal(data, &saved) == nil && saved.Endpoint == q.endpoint &&
				len(saved.Batch.Events) == 1 && saved.Batch.Events[0].Observation.Status != "running" &&
				matchesOpen(path, saved.Batch.Events[0]) {
				q.retire(path)
				return
			}
		}
		q.fail(errors.New("fancysauce: cannot verify stored factory end"))
		return
	} else if !errors.Is(err, os.ErrNotExist) {
		q.warn(recoveryWarning)
		return
	}
	data, err := os.ReadFile(path)
	var open openStep
	if err != nil || json.Unmarshal(data, &open) != nil || open.Endpoint == "" {
		q.warn("cannot recover invalid factory open step")
		return
	}
	if open.Endpoint != q.endpoint {
		q.warn("factory outbox contains open steps for another endpoint")
		return
	}
	e := open.Start
	o := &e.Observation
	now := time.Now().UTC()
	endKey := key("finish", e.TenantID, e.IntegrationID, e.Host, open.LaunchID)
	if e.Version != 2 || !validID(e.TenantID) || !validID(e.IntegrationID) || !validID(e.Host) ||
		!refID.MatchString(open.LaunchID) || !refID.MatchString(o.JobID) ||
		!validID(o.StepID) || o.Attempt < 1 || o.Role != "agent" || o.Status != "running" ||
		o.StartedAt.IsZero() || o.StartedAt.After(now) || !o.EndedAt.IsZero() ||
		e.EventKey != key("start", e.TenantID, e.IntegrationID, e.Host, open.LaunchID) ||
		filepath.Base(path) != "open-"+endKey+".json" {
		q.warn("cannot recover invalid factory open step")
		return
	}

	o.Status, o.EndedAt, e.EventKey = "cancelled", open.Activity, endKey
	if o.EndedAt.Before(o.StartedAt) {
		o.EndedAt = o.StartedAt
	}
	if o.EndedAt.After(now) {
		o.EndedAt = now
	}
	if err := writeOutbox(final, outboxFile{q.endpoint, Batch{Events: []Event{e}}, true}); err != nil {
		q.fail(errOutboxWrite)
		return
	}
	q.retire(path)
}
