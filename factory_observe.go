package fancysauce

import (
	"bytes"
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
)

// ErrObservationConflict signals conflicting ends or outcomes for one attempt.
var ErrObservationConflict = errors.New("fancysauce: conflicting step outcomes")

// Observe queues an externally timed event. An end during worker launch
// includes the pending start in the same batch. Supply Role, Status, StartedAt
// and (except for running) EndedAt. SessionID is optional.
// Replay an unchanged event safely, including after restarting the scheduler.
func (j Job) Observe(ctx context.Context, step Step, in Observation) (Batch, error) {
	if err := ctx.Err(); err != nil {
		return Batch{}, err
	}
	if !j.open() {
		return Batch{}, errClosed
	}
	if !j.FactoryAttributionEnabled() {
		return Batch{}, nil
	}
	obs, err := j.observation(step)
	if err != nil {
		return Batch{}, err
	}
	if !refID.MatchString(in.Role) || in.StartedAt.IsZero() {
		return Batch{}, errors.New("fancysauce: expected step role and start time")
	}
	phase := "finish"
	switch in.Status {
	case "running":
		phase = "start"
		if !in.EndedAt.IsZero() {
			return Batch{}, errors.New("fancysauce: running step has an end time")
		}
	case "completed", "succeeded", "failed", "cancelled", "skipped":
		if in.EndedAt.IsZero() || in.EndedAt.Before(in.StartedAt) {
			return Batch{}, errors.New("fancysauce: invalid step end time")
		}
	default:
		return Batch{}, errors.New("fancysauce: invalid step status")
	}
	if in.SessionID != "" && !validID(in.SessionID) {
		return Batch{}, errors.New("fancysauce: invalid session ID")
	}
	obs.Role, obs.Status, obs.SessionID = in.Role, in.Status, in.SessionID
	obs.StartedAt, obs.EndedAt = in.StartedAt.UTC(), in.EndedAt.UTC()
	scope := j.factory.scope
	event := Event{Scope: scope, Version: 2, Observation: obs, EventKey: observationKey(scope, obs, phase)}
	if phase == "finish" && step.LaunchID != "" {
		event.EventKey = key("finish", scope.TenantID, scope.IntegrationID, scope.Host, step.LaunchID)
	}
	q := &j.factory.client.factory
	if q.owner != nil {
		if !q.beginStep() {
			return Batch{}, errClosed
		}
		defer q.endStep()
	}
	var batch Batch
	var open string
	var saved chan struct{}
	if phase == "finish" {
		var p *stepProgress
		p, saved, err = q.rememberEnd(&event)
		if err != nil {
			return Batch{}, err
		}
		if p != nil {
			// Serialize with any in-flight progress write. Once the watchdog
			// owns this end, neither progress nor the worker may reopen it.
			p.mu.Lock()
			p.done = true
			p.includeStart(&batch, obs.StartedAt)
			open = p.open
			p.mu.Unlock()
		}
	} else if _, err := json.Marshal(event); err != nil {
		return Batch{}, err
	}
	batch.Events = append(batch.Events, event)
	q.enqueue(batch, open, saved)
	return batch, nil
}

func observationKey(scope Scope, obs Observation, phase string) string {
	return key("observe", phase, scope.TenantID, scope.IntegrationID, scope.Host, obs.JobID, obs.StepID, strconv.Itoa(obs.Attempt))
}

// The receiver arbitrates older and cross-process conflicts. Keep recent
// attempts in insertion order, independent of launch ID and worker type.
const factoryEndLimit = 4096

type factoryEnd struct {
	id              string
	finish, outcome *Observation
	saved           chan struct{} // Closed after attempting to save the completion and retire the open record.
}

// Register the agent under the same lock that elects the first end.
// No file or callback work is done while holding the queue lock.
func (q *factoryQueue) register(id string, p *stepProgress) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.ends[id] != nil || q.attempts[id] != nil {
		return false
	}
	if q.attempts == nil {
		q.attempts = make(map[string]*stepProgress)
	}
	q.attempts[id] = p
	return true
}

func (q *factoryQueue) unregister(id string) {
	q.mu.Lock()
	delete(q.attempts, id)
	q.mu.Unlock()
}

// Called with q.mu held. Both records share one slot and eviction lifetime.
func (q *factoryQueue) endFor(id string) *factoryEnd {
	if entry := q.ends[id]; entry != nil {
		return entry.Value.(*factoryEnd)
	}
	if q.ends == nil {
		q.ends = make(map[string]*list.Element)
	}
	if len(q.ends) == factoryEndLimit {
		first := q.endOrder.Remove(q.endOrder.Front()).(*factoryEnd)
		delete(q.ends, first.id)
	}
	end := &factoryEnd{id: id}
	q.ends[id] = q.endOrder.PushBack(end)
	return end
}

func snapshot(o Observation) *Observation {
	o.Links = slices.Clone(o.Links)
	return &o
}

func matchesObservation(old *Observation, data []byte) bool {
	previous, err := json.Marshal(old)
	return err == nil && bytes.Equal(previous, data)
}

func (q *factoryQueue) rememberEnd(e *Event) (*stepProgress, chan struct{}, error) {
	id := observationKey(e.Scope, e.Observation, "finish")
	q.mu.Lock()
	defer q.mu.Unlock()
	p := q.attempts[id]
	if e.Observation.SessionID == "" {
		// Keep the session on a watchdog end and on retries of that end.
		if entry := q.ends[id]; entry != nil && entry.Value.(*factoryEnd).finish != nil {
			e.Observation.SessionID = entry.Value.(*factoryEnd).finish.SessionID
		} else if p != nil {
			e.Observation.SessionID = p.start.Observation.SessionID
		}
	}
	data, err := json.Marshal(e.Observation)
	if err != nil {
		return nil, nil, err
	}
	end := q.endFor(id)
	if end.finish != nil {
		if !matchesObservation(end.finish, data) {
			return nil, nil, ErrObservationConflict
		}
		return nil, nil, nil
	}
	if end.outcome != nil && e.Observation.Status != "completed" {
		return nil, nil, ErrObservationConflict
	}
	// A correction gets its own write barrier even when an accepted
	// outcome kept the attempt in the cache after a rejected finish.
	var saved chan struct{}
	if p != nil && q.owner != nil && e.Observation.Status == "completed" {
		saved = make(chan struct{})
	}
	end.finish, end.saved = snapshot(e.Observation), saved
	return p, saved, nil
}

// Called with q.mu held. An old rejection must not clear a newer correction
// or remove the other record for this attempt.
func (q *factoryQueue) forgetEnd(e Event) {
	id := observationKey(e.Scope, e.Observation, "finish")
	if entry := q.ends[id]; entry != nil {
		end := entry.Value.(*factoryEnd)
		record := &end.finish
		if e.EventKey == observationKey(e.Scope, e.Observation, "outcome") {
			record = &end.outcome
		}
		data, err := json.Marshal(e.Observation)
		if err == nil && matchesObservation(*record, data) {
			*record = nil
			if end.finish == nil && end.outcome == nil {
				q.endOrder.Remove(entry)
				delete(q.ends, id)
			}
		}
	}
}
