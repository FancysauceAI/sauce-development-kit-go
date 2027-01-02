package fancysauce

import (
	"context"
	"sync"
	"time"
)

type progressKey struct{}

// ReportProgress reports the first valid session ID in an Invoke context.
// Duplicate reports and calls outside the invocation have no effect.
func ReportProgress(ctx context.Context, update Result) {
	p, _ := ctx.Value(progressKey{}).(*stepProgress)
	if p == nil || !validID(update.SessionID) {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done || p.session != "" {
		return
	}
	p.session = update.SessionID
	if !p.start.Observation.StartedAt.IsZero() {
		p.reportSession()
	}
}

type stepProgress struct {
	mu            sync.Mutex
	q             *factoryQueue
	launchID      string
	start         Event
	open, session string
	batch         Batch
	done          bool
}

func (p *stepProgress) started(at time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.done && p.start.Observation.StartedAt.IsZero() {
		p.start.Observation.StartedAt = at
		p.running(p.start)
		if p.session != "" {
			p.reportSession()
		}
	}
}

func (p *stepProgress) event(kind string, obs Observation) Event {
	e := p.start
	e.EventKey = key(kind, e.TenantID, e.IntegrationID, e.Host, p.launchID)
	e.Observation = obs
	return e
}

func (p *stepProgress) reportSession() {
	// A watchdog can claim the finish under q.mu while a disk write is pending.
	p.q.mu.Lock()
	p.start.Observation.SessionID = p.session
	p.q.mu.Unlock()
	p.running(p.event("session", p.start.Observation))
}

func (p *stepProgress) running(e Event) {
	p.track()
	p.batch.Events = append(p.batch.Events, e)
	p.q.enqueue(Batch{Events: []Event{e}}, "", nil)
}

// When a watchdog or a startup failure ends a pending launch, publish the
// pair together without creating an open record. The caller holds p.mu.
func (p *stepProgress) includeStart(batch *Batch, at time.Time) {
	if p.start.Observation.StartedAt.IsZero() {
		start := p.start
		start.Observation.StartedAt = at
		batch.Events = append(batch.Events, start)
	}
}

func (p *stepProgress) finish(r Result, obs Observation) error {
	obs.SessionID = p.start.Observation.SessionID
	if obs.SessionID == "" && validID(r.SessionID) {
		obs.SessionID = r.SessionID
	}
	end := p.event("finish", obs)
	_, saved, err := p.q.rememberEnd(&end)
	if err != nil {
		return err
	}
	var delta Batch
	p.includeStart(&delta, obs.StartedAt)
	delta.Events = append(delta.Events, end)
	p.batch.Events = append(p.batch.Events, delta.Events...)
	p.q.enqueue(delta, p.open, saved)
	return nil
}
