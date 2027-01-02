package fancysauce

import (
	"context"
	"slices"
	"sync"
	"time"
)

type progressKey struct{}

// ReportProgress records verified identities from an Invoke context.
// Reports may repeat earlier IDs. Calls outside the invocation have no effect.
func ReportProgress(ctx context.Context, update Result) {
	p, _ := ctx.Value(progressKey{}).(*stepProgress)
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done {
		return
	}
	if p.start.Observation.StartedAt.IsZero() {
		// Worker.Start still owns the request slice and may reuse it.
		update.Requests = slices.Clone(update.Requests)
		p.pending = append(p.pending, update)
		return
	}
	p.record(update, nil)
}

type stepProgress struct {
	mu      sync.Mutex
	job     Job
	launch  Evidence
	start   Event
	open    string
	session string
	pending []Result
	seen    map[string]bool
	batch   Batch
	done    bool
}

func (p *stepProgress) started(at time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.done && p.start.Observation.StartedAt.IsZero() {
		p.start.Observation.StartedAt = at
		p.queue(Batch{Events: []Event{p.start}}, false, nil)
		for _, update := range p.pending {
			p.record(update, nil)
		}
		p.pending = nil
	}
}

func (p *stepProgress) event(kind string, obs Observation) Event {
	l := p.launch
	return Event{Scope: l.Scope, Version: 2, Observation: obs,
		EventKey: key(kind, l.TenantID, l.IntegrationID, l.Host, l.LaunchID)}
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

func (p *stepProgress) record(r Result, final *Observation) error {
	var delta Batch
	var saved chan struct{}
	if !r.NoCollector {
		p.identities(&delta, r, final == nil)
	}
	if final != nil {
		end := p.event("finish", p.linked(*final))
		q := &p.job.factory.client.factory
		var err error
		if _, saved, err = q.rememberEnd(end); err != nil {
			return err
		}
		p.includeStart(&delta, final.StartedAt)
		delta.Events = append(delta.Events, end)
	}
	if len(delta.Events)+len(delta.Evidence) > 0 {
		p.queue(delta, final == nil, saved)
	}
	return nil
}

// Session and installation may arrive in either order. Only the first verified
// pair and the first complete claim for each request key can be published.
func (p *stepProgress) identities(delta *Batch, r Result, live bool) {
	id := p.job.CollectorInstallID(r.InstallID)
	if id != "" && p.launch.InstallID != "" && id != p.launch.InstallID ||
		r.SessionID != "" && p.session != "" && r.SessionID != p.session {
		return
	}
	linked := p.session != "" && p.launch.InstallID != ""
	if p.launch.InstallID == "" && id != "" {
		p.launch.InstallID = id
		delta.Evidence = append(delta.Evidence, p.launch)
	}
	if validID(r.SessionID) {
		p.session = r.SessionID
	}
	if p.session == "" || p.launch.InstallID == "" {
		return
	}
	if live && !linked {
		delta.Events = append(delta.Events, p.event("session", p.linked(p.start.Observation)))
	}
	for _, request := range r.Requests {
		row, ok := p.launch.request(p.session, request)
		if ok && !p.seen[row.EventKey] {
			p.seen[row.EventKey] = true
			delta.Evidence = append(delta.Evidence, row)
		}
	}
}

func (p *stepProgress) linked(obs Observation) Observation {
	if p.session != "" && p.launch.InstallID != "" {
		obs.Links = append(slices.Clone(obs.Links), Link{Kind: "original_session", Source: p.launch.Provider, InstallID: p.launch.InstallID, ID: p.session})
	}
	return obs
}

func (p *stepProgress) queue(delta Batch, progress bool, saved chan struct{}) {
	p.batch.Events = append(p.batch.Events, delta.Events...)
	p.batch.Evidence = append(p.batch.Evidence, delta.Evidence...)
	open := p.open
	if !p.done {
		p.track()
		open = ""
	}
	p.job.factory.client.factory.enqueue(delta, progress, open, saved)
}
