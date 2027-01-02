package fancysauce

import (
	"context"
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
	event := Event{Scope: scope, Version: 2, Observation: obs,
		EventKey: key("observe", phase, scope.TenantID, scope.IntegrationID, scope.Host, j.id, obs.StepID, strconv.Itoa(obs.Attempt))}
	data, err := json.Marshal(event)
	if err != nil {
		return Batch{}, err
	}
	q := &j.factory.client.factory
	if phase == "finish" {
		// Concurrent writers on this client see a conflict immediately. Other
		// processes use the same event key and get the receiver's 409 at flush.
		digest := key(string(data))
		if old, loaded := q.ends.LoadOrStore(event.EventKey, digest); loaded && old != digest {
			return Batch{}, ErrObservationConflict
		}
	}
	batch := Batch{Events: []Event{event}}
	q.enqueue(batch, false)
	return batch, nil
}
