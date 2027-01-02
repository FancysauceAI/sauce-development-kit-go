package fancysauce

import (
	"context"
	"slices"
	"sync"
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
	if !p.done {
		p.record(update, nil)
	}
}

type stepProgress struct {
	mu      sync.Mutex
	job     Job
	launch  Evidence
	start   Event
	session string
	seen    map[string]bool
	batch   Batch
	done    bool
}

func (p *stepProgress) event(kind string, obs Observation) Event {
	l := p.launch
	return Event{Scope: l.Scope, Version: 2, Observation: obs,
		EventKey: key(kind, l.TenantID, l.IntegrationID, l.Host, l.LaunchID)}
}

// The first verified session and each request key are immutable for this launch.
func (p *stepProgress) record(r Result, final *Observation) {
	var delta Batch
	if !r.NoCollector {
		id := p.job.CollectorInstallID(r.InstallID)
		if p.launch.InstallID == "" && id != "" {
			p.launch.InstallID = id
			delta.Evidence = append(delta.Evidence, p.launch)
		}
		if p.launch.InstallID != "" && (id == "" || id == p.launch.InstallID) {
			if p.session == "" && validID(r.SessionID) {
				p.session = r.SessionID
				if final == nil {
					delta.Events = append(delta.Events, p.event("session", p.linked(p.start.Observation)))
				}
			}
			if p.session != "" && (r.SessionID == "" || r.SessionID == p.session) {
				for _, request := range r.Requests {
					row, ok := p.launch.request(p.session, request)
					if ok && !p.seen[row.EventKey] {
						p.seen[row.EventKey] = true
						delta.Evidence = append(delta.Evidence, row)
					}
				}
			}
		}
	}
	if final != nil {
		delta.Events = append(delta.Events, p.event("finish", p.linked(*final)))
	}
	if len(delta.Events)+len(delta.Evidence) > 0 {
		p.queue(delta, final == nil)
	}
}

func (p *stepProgress) linked(obs Observation) Observation {
	if p.session != "" {
		obs.Links = append(slices.Clone(obs.Links), Link{Kind: "original_session", Source: p.launch.Provider, InstallID: p.launch.InstallID, ID: p.session})
	}
	return obs
}

func (p *stepProgress) queue(delta Batch, progress bool) {
	p.batch.Events = append(p.batch.Events, delta.Events...)
	p.batch.Evidence = append(p.batch.Evidence, delta.Evidence...)
	p.job.factory.client.factory.enqueue(delta, progress)
}
