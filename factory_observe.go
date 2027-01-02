package fancysauce

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strconv"
)

// ErrObservationConflict signals two different terminal observations of an attempt.
var ErrObservationConflict = errors.New("fancysauce: conflicting step outcomes")

// Observe queues one externally timed event. Supply Role, Status, StartedAt
// and (except for running) EndedAt. Job and Step supply all identities.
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
	obs.Role, obs.Status = in.Role, in.Status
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
	var open string
	if phase == "finish" {
		p, err := q.rememberEnd(event)
		if err != nil {
			return Batch{}, err
		}
		if p != nil {
			// Serialize with any in-flight progress write. Once the watchdog
			// owns this end, neither progress nor the worker may reopen it.
			p.mu.Lock()
			p.done = true
			open = p.open
			p.mu.Unlock()
		}
	} else if _, err := json.Marshal(event); err != nil {
		return Batch{}, err
	}
	batch := Batch{Events: []Event{event}}
	q.enqueue(batch, false, open)
	return batch, nil
}

func observationKey(scope Scope, obs Observation, phase string) string {
	return key("observe", phase, scope.TenantID, scope.IntegrationID, scope.Host, obs.JobID, obs.StepID, strconv.Itoa(obs.Attempt))
}

// The receiver arbitrates older and cross-process conflicts. Keep recent
// attempts in insertion order, independent of launch ID and worker type.
const factoryEndLimit = 4096

type factoryEnd struct {
	id     string
	digest [sha256.Size]byte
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

func (q *factoryQueue) rememberEnd(e Event) (*stepProgress, error) {
	data, err := json.Marshal(e.Observation)
	if err != nil {
		return nil, err
	}
	end := factoryEnd{observationKey(e.Scope, e.Observation, "finish"), sha256.Sum256(data)}
	q.mu.Lock()
	defer q.mu.Unlock()
	if old := q.ends[end.id]; old != nil {
		if old.Value.(factoryEnd).digest != end.digest {
			return nil, ErrObservationConflict
		}
		return nil, nil
	}
	if q.ends == nil {
		q.ends = make(map[string]*list.Element)
	}
	if len(q.ends) == factoryEndLimit {
		first := q.endOrder.Remove(q.endOrder.Front()).(factoryEnd)
		delete(q.ends, first.id)
	}
	q.ends[end.id] = q.endOrder.PushBack(end)
	return q.attempts[end.id], nil
}

// Called with q.mu held. An old rejection must not clear a newer correction.
func (q *factoryQueue) forgetEnd(e Event) {
	id := observationKey(e.Scope, e.Observation, "finish")
	if entry := q.ends[id]; entry != nil {
		data, err := json.Marshal(e.Observation)
		if err == nil && entry.Value.(factoryEnd).digest == sha256.Sum256(data) {
			q.endOrder.Remove(entry)
			delete(q.ends, id)
		}
	}
}
