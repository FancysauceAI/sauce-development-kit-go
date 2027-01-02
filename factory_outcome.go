package fancysauce

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
)

// Outcome queues a verdict for a completed attempt. Supply Status (succeeded,
// failed or cancelled) and optionally EndedAt. After a restart, supply the
// original Role and StartedAt too. Replay the returned observation unchanged
// to preserve any session links. Use Observe to end a running step instead.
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
	obs, err = q.rememberOutcome(id, obs, in)
	if err != nil {
		return Batch{}, err
	}
	event := Event{Scope: scope, Version: 2, Observation: obs, EventKey: observationKey(scope, obs, "outcome")}
	batch := Batch{Events: []Event{event}}
	// An outcome never owns the open step or its final batch.
	q.enqueue(batch, false, "", nil)
	return batch, nil
}

func (q *factoryQueue) rememberOutcome(id string, obs, in Observation) (Observation, error) {
	q.mu.Lock()
	// A crash must not leave a durable verdict alongside an open step
	// that recovery would cancel. Wait only for the completion write.
	if entry := q.ends[id]; entry != nil {
		if saved := entry.Value.(*factoryEnd).saved; saved != nil {
			q.mu.Unlock()
			<-saved
			q.mu.Lock()
		}
	}
	defer q.mu.Unlock()
	if entry := q.ends[id]; entry != nil {
		end := entry.Value.(*factoryEnd)
		base := end.finish
		if base != nil && base.Status != "completed" {
			return Observation{}, ErrObservationConflict
		}
		if end.outcome != nil {
			base = end.outcome
		}
		if in.Role != "" && in.Role != base.Role || !in.StartedAt.IsZero() && !in.StartedAt.Equal(base.StartedAt) {
			return Observation{}, ErrObservationConflict
		}
		obs = *snapshot(*base)
	} else {
		if q.attempts[id] != nil {
			return Observation{}, ErrObservationConflict
		}
		if !refID.MatchString(in.Role) || in.StartedAt.IsZero() {
			return Observation{}, errors.New("fancysauce: expected step role and start time")
		}
		obs.Role, obs.StartedAt = in.Role, in.StartedAt.UTC()
		// Handoffs still come from Step. An exact replay may also carry
		// the original session appended by the worker.
		if n := len(in.Links); n > 0 {
			last := in.Links[n-1]
			if last.Kind == "original_session" && (last.Source == claude || last.Source == codex) &&
				validID(last.InstallID) && validID(last.ID) {
				obs.Links = append(obs.Links, Link{Kind: last.Kind, Source: last.Source, InstallID: last.InstallID, ID: last.ID})
			}
			if !slices.Equal(obs.Links, in.Links) {
				return Observation{}, ErrObservationConflict
			}
		}
	}
	obs.Status, obs.EndedAt = in.Status, in.EndedAt.UTC()
	if obs.EndedAt.IsZero() {
		// The receiver takes the latest end. A stable lower bound preserves
		// the completion time even when a new process doesn't know it.
		obs.EndedAt = obs.StartedAt
	}
	if obs.EndedAt.Before(obs.StartedAt) {
		return Observation{}, errors.New("fancysauce: invalid step end time")
	}
	data, err := json.Marshal(obs)
	if err != nil {
		return Observation{}, err
	}
	end := q.endFor(id)
	if end.outcome != nil && !matchesObservation(end.outcome, data) {
		return Observation{}, ErrObservationConflict
	}
	end.outcome = snapshot(obs)
	return obs, nil
}
