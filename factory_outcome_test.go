package fancysauce_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

// Each receiver serves one attempt. Keep retries so tests can also count
// deliveries, independently of the merged status.
type outcomeReceiver struct {
	mu      sync.Mutex
	events  []fs.Event
	offline atomic.Bool
}

func (r *outcomeReceiver) endpoint(t *testing.T) string {
	return factoryReceiver(t, r.receive)
}

func (r *outcomeReceiver) receive(w http.ResponseWriter, b fs.Batch) {
	if r.offline.Load() {
		w.WriteHeader(503)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	events := append(r.events, b.Events...)
	for i, e := range b.Events {
		for _, old := range events[:len(r.events)+i] {
			if old.EventKey == e.EventKey && !reflect.DeepEqual(old, e) {
				w.WriteHeader(409)
				_ = json.NewEncoder(w).Encode(map[string]any{"conflicts": []any{map[string]string{
					"integrationId": e.IntegrationID, "host": e.Host, "jobId": e.Observation.JobID,
					"eventKey": e.EventKey, "recordType": "event",
				}}})
				return
			}
		}
	}
	r.events = events
	w.WriteHeader(204)
}

func (r *outcomeReceiver) check(t *testing.T, want string, count int) fs.Observation {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.events) != count {
		t.Fatalf("got %d events, want %d: %+v", len(r.events), count, r.events)
	}
	events := slices.Clone(r.events)
	slices.Reverse(events)
	got := joinStep(t, events)
	if got.Status != want {
		t.Fatalf("merged status %s, want %s", got.Status, want)
	}
	return got
}

func TestOutcome(t *testing.T) {
	for _, status := range []string{"succeeded", "failed", "cancelled"} {
		t.Run(status, func(t *testing.T) {
			var r outcomeReceiver
			cfg := fs.Config{Endpoint: r.endpoint(t)}
			c, f := deliveryClient(t, cfg)
			job := f.Job("job")
			step := fs.Step{Name: "build", Visit: 2, Attempt: 3, LaunchID: "launch", ParentStepID: "plan/1",
				Handoff: &fs.Handoff{Host: "origin", IntegrationID: "upstream", ExecutionID: "task"}}
			b, err := job.Claude(t.Context(), step, func(context.Context, []string) (fs.Result, error) {
				return fs.Result{SessionID: "session"}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			end := b.Events[1]
			want := end.Observation
			want.Links = slices.Clone(want.Links)
			end.Observation.Links[0].Host = "changed"
			in := fs.Observation{Status: status}
			if status == "failed" {
				in.EndedAt = want.EndedAt.Add(time.Second)
				want.EndedAt = in.EndedAt
			}
			want.Status = status
			first, err := job.Outcome(t.Context(), step, in)
			if err != nil || len(first.Events) != 1 || first.Events[0].EventKey == end.EventKey {
				t.Fatal("missing independent outcome", first, err)
			}
			repeat, err := job.Outcome(t.Context(), step, in)
			if err != nil || !reflect.DeepEqual(first, repeat) || first.Events[0].Observation.SessionID != "" || !slices.Equal(first.Events[0].Observation.Links, want.Links) {
				t.Fatal("changed outcome or included session", repeat, err)
			}
			repeat.Events[0].Observation.Links[0].Host = "mutated"
			if err := c.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got := r.check(t, status, 4); !reflect.DeepEqual(got, want) {
				t.Fatal("lost timing or links", got, want)
			}

			next, f := deliveryClient(t, cfg)
			step.LaunchID = ""
			replay, err := f.Job("job").Outcome(t.Context(), step, in)
			if err != nil || !reflect.DeepEqual(first, replay) {
				t.Fatal("restart changed outcome", replay, err)
			}
			data, err := json.Marshal(first.Events[0].Observation)
			if err != nil || bytes.Contains(data, []byte(`"role"`)) || bytes.Contains(data, []byte(`"startedAt"`)) ||
				bytes.Contains(data, []byte(`"endedAt"`)) == in.EndedAt.IsZero() || bytes.Contains(data, []byte("0001-01-01")) {
				t.Fatal("unexpected outcome fields", string(data), err)
			}
			if err := next.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			r.check(t, status, 5)
		})
	}
}

func TestConcurrentOutcomesDuringRun(t *testing.T) {
	var r outcomeReceiver
	c, f := deliveryClient(t, fs.Config{Endpoint: r.endpoint(t), FactoryOutbox: t.TempDir()})
	job, step := f.Job("job"), fs.Step{Name: "build"}
	var verdict string
	b, err := job.Codex(t.Context(), step, func(ctx context.Context, _ []string) (fs.Result, error) {
		// A watchdog can finish the attempt before the worker returns.
		now := time.Now()
		end, err := job.Observe(ctx, step, fs.Observation{Role: "agent", Status: "completed", StartedAt: now, EndedAt: now})
		if err != nil || len(end.Events) != 1 || end.Events[0].Observation.Status != "completed" {
			t.Fatal("missing watchdog end", err)
		}
		type result struct {
			status string
			err    error
		}
		results := make(chan result, 2)
		for _, status := range []string{"succeeded", "failed"} {
			go func() {
				_, err := job.Outcome(t.Context(), step, fs.Observation{Status: status})
				results <- result{status, err}
			}()
		}
		winner, other := <-results, <-results
		if winner.err != nil {
			winner, other = other, winner
		}
		if winner.err != nil || !errors.Is(other.err, fs.ErrObservationConflict) {
			t.Fatal("expected one winner", winner, other)
		}
		verdict = winner.status
		return fs.Result{}, nil
	})
	if err != nil || len(b.Events) != 1 || b.Events[0].Observation.Status != "running" {
		t.Fatal("worker replaced watchdog end", err, b)
	}
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.check(t, verdict, 3)
}

func TestOutcomeFinalEnds(t *testing.T) {
	for _, tc := range []struct {
		status string
		err    error
	}{
		{"failed", errors.New("worker failure")}, {"cancelled", context.Canceled}, {"completed", nil},
	} {
		t.Run(tc.status, func(t *testing.T) {
			var r outcomeReceiver
			c, f := deliveryClient(t, fs.Config{Endpoint: r.endpoint(t)})
			job, step := f.Job("job"), fs.Step{Name: "build"}
			_, err := job.Claude(t.Context(), step, func(context.Context, []string) (fs.Result, error) {
				if _, err := job.Outcome(t.Context(), step, fs.Observation{Status: "failed", Role: "agent", StartedAt: time.Now()}); !errors.Is(err, fs.ErrObservationConflict) {
					t.Error("ended running worker", err)
				}
				return fs.Result{}, tc.err
			})
			if err != tc.err {
				t.Fatal(err)
			}
			if tc.err != nil {
				if _, err := job.Outcome(t.Context(), step, fs.Observation{Status: "succeeded"}); !errors.Is(err, fs.ErrObservationConflict) {
					t.Fatal("overrode final end", err)
				}
			}
			if err := c.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			r.check(t, tc.status, 2)
		})
	}
}

func TestOutcomeDisabled(t *testing.T) {
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, _ fs.Batch) { t.Error("unexpected record"); w.WriteHeader(204) })
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint, DisableFactoryAttribution: true})
	for _, job := range []fs.Job{{}, f.Job("job")} {
		b, err := job.Outcome(t.Context(), fs.Step{Name: "build"}, fs.Observation{Status: "succeeded"})
		if err != nil || len(b.Events) != 0 {
			t.Fatal(b, err)
		}
	}
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestOutcomeObservedStep(t *testing.T) {
	var r outcomeReceiver
	cfg := fs.Config{Endpoint: r.endpoint(t)}
	c, f := deliveryClient(t, cfg)
	job, step := f.Job("job"), fs.Step{Name: "approval"}
	start := time.Unix(100, 0)
	obs := fs.Observation{Status: "completed", Role: "human", StartedAt: start, EndedAt: start.Add(time.Minute)}
	if _, err := job.Observe(t.Context(), step, obs); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []fs.Observation{
		{Status: "skipped"}, {Status: "completed"}, {Status: "running"},
		{Status: "failed", EndedAt: start.Add(-time.Second)},
	} {
		if _, err := job.Outcome(t.Context(), step, bad); err == nil {
			t.Fatal("accepted invalid outcome", bad)
		}
	}
	first, err := job.Outcome(t.Context(), step, fs.Observation{Status: "succeeded"})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	next, f := deliveryClient(t, cfg)
	// Only the step, status and optional end affect a replay.
	in := fs.Observation{Status: "succeeded", Role: "agent", StartedAt: start.Add(time.Second),
		Links: []fs.Link{{Kind: "handoff", Host: "other"}}}
	replay, err := f.Job("job").Outcome(t.Context(), step, in)
	if err != nil || !reflect.DeepEqual(first, replay) {
		t.Fatal("replay changed", err)
	}
	if err := next.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}

	// A different process has no local conflict history. The receiver must
	// see the same outcome key and reject a change to its payload.
	last, f := deliveryClient(t, cfg)
	in.Status = "failed"
	if _, err := f.Job("job").Outcome(t.Context(), step, in); err != nil {
		t.Fatal(err)
	}
	var conflict *fs.HTTPError
	if err := last.Shutdown(t.Context()); !errors.As(err, &conflict) || conflict.StatusCode != 409 {
		t.Fatal("missing cross-process conflict", err)
	}
	r.check(t, "succeeded", 3)
}

func TestOutcomeRejectedCompletion(t *testing.T) {
	var r outcomeReceiver
	// Hold the first completion until the verdict has been queued. Reject
	// just that record, allowing the sender to split a combined request.
	ready := make(chan struct{})
	release := sync.OnceFunc(func() { close(ready) })
	defer release()
	var rejected atomic.Bool
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		for _, e := range b.Events {
			if e.Observation.Status == "completed" && !rejected.Load() {
				<-ready
				if len(b.Events) == 1 {
					rejected.Store(true)
				}
				w.WriteHeader(400)
				return
			}
		}
		r.receive(w, b)
	})
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint, FactoryOutbox: t.TempDir()})
	job, step := f.Job("job"), fs.Step{Name: "build", LaunchID: "saved"}
	b, err := job.Codex(t.Context(), step, func(context.Context, []string) (fs.Result, error) {
		return fs.Result{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := job.Outcome(t.Context(), step, fs.Observation{Status: "succeeded"}); err != nil {
		t.Fatal(err)
	}
	release()
	if c.ForceFlush(t.Context()) == nil || !rejected.Load() {
		t.Fatal("missing completion rejection")
	}
	if _, err := job.Outcome(t.Context(), step, fs.Observation{Status: "failed"}); !errors.Is(err, fs.ErrObservationConflict) {
		t.Fatal("lost accepted outcome", err)
	}
	if _, err := job.Observe(t.Context(), step, b.Events[1].Observation); err != nil {
		t.Fatal(err)
	}
	_ = c.Shutdown(t.Context())
	r.check(t, "succeeded", 3)
}
