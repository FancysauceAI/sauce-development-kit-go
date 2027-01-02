package fancysauce

import (
	"context"
	"encoding/json"
	"errors"
)

// Outcome queues a verdict for a completed attempt. Supply Status (succeeded,
// failed or cancelled) and optionally EndedAt. Role, StartedAt, SessionID and Links
// are ignored. The receiver merges the worker's timing and session ID.
// Use the same Step on replay, including its parent and handoff.
func (j Job) Outcome(ctx context.Context, step Step, in Observation) (Batch, error) {
	if j == (Job{}) {
		return Batch{}, nil
	}
	if !j.open() {
		return Batch{}, errClosed
	}
	if !j.FactoryAttributionEnabled() {
		return Batch{}, nil
	}
	if err := ctx.Err(); err != nil {
		return Batch{}, err
	}
	obs, err := j.observation(step)
	if err != nil {
		return Batch{}, err
	}
	switch in.Status {
	case "succeeded", "failed", "cancelled":
	default:
		return Batch{}, errors.New("fancysauce: invalid step outcome")
	}
	q := &j.factory.client.factory
	if q.owner != nil {
		if !q.beginStep() {
			return Batch{}, errClosed
		}
		defer q.endStep()
	}
	scope := j.factory.scope
	id := observationKey(scope, obs, "finish")
	obs.Status, obs.EndedAt = in.Status, in.EndedAt.UTC()
	if err := q.rememberOutcome(ctx, id, obs); err != nil {
		return Batch{}, err
	}
	event := Event{Scope: scope, Version: 2, Observation: obs, EventKey: observationKey(scope, obs, "outcome")}
	batch := Batch{Events: []Event{event}}
	// An outcome never owns the open step or its final batch.
	q.enqueue(batch, "", nil)
	return batch, nil
}

func (q *factoryQueue) rememberOutcome(ctx context.Context, id string, obs Observation) error {
	data, err := json.Marshal(obs)
	if err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	// A crash must not leave a durable verdict alongside an open step
	// that recovery would cancel. Never wait or touch disk under q.mu.
	for {
		if entry := q.ends[id]; entry != nil {
			end := entry.Value.(*factoryEnd)
			if saved := end.saved; saved != nil {
				q.mu.Unlock()
				select {
				case <-ctx.Done():
				case <-saved:
				}
				q.mu.Lock()
				if err := ctx.Err(); err != nil {
					return err
				}
				if end.saved == saved {
					end.saved = nil
				}
				continue
			}
		}
		open := q.retryRemoval[id]
		if open == "" {
			break
		}
		q.mu.Unlock()
		err := removeOpen(open)
		q.mu.Lock()
		if err != nil {
			return err
		}
		if q.retryRemoval[id] == open {
			delete(q.retryRemoval, id)
		}
	}
	if entry := q.ends[id]; entry != nil {
		end := entry.Value.(*factoryEnd)
		if finish := end.finish; finish != nil {
			if finish.Status != "completed" {
				return ErrObservationConflict
			}
			if !obs.EndedAt.IsZero() && obs.EndedAt.Before(finish.StartedAt) {
				return errors.New("fancysauce: invalid step end time")
			}
		}
	} else if q.attempts[id] != nil {
		return ErrObservationConflict
	}
	end := q.endFor(id)
	if end.outcome != nil && !matchesObservation(end.outcome, data) {
		return ErrObservationConflict
	}
	end.outcome = snapshot(obs)
	return nil
}
