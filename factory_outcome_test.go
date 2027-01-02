package fancysauce_test

import (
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
			short := fs.Step{Name: "build", Visit: 2, Attempt: 3}
			first, err := job.Outcome(t.Context(), short, in)
			if err != nil || len(first.Events) != 1 || len(first.Evidence) != 0 || first.Events[0].EventKey == end.EventKey {
				t.Fatal("missing independent outcome", first, err)
			}
			repeat, err := job.Outcome(t.Context(), step, in)
			if err != nil || !reflect.DeepEqual(first, repeat) || !slices.Equal(first.Events[0].Observation.Links, want.Links) {
				t.Fatal("changed outcome", repeat, err)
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
			in.StartedAt, in.Role, in.Links = want.StartedAt, want.Role, want.Links
			replay, err := f.Job("job").Outcome(t.Context(), step, in)
			if err != nil || !reflect.DeepEqual(first, replay) {
				t.Fatal("restart changed outcome", replay, err)
			}
			if err := next.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			r.check(t, status, 5)
		})
	}
}

func TestOutcomeDuringCleanup(t *testing.T) {
	var r outcomeReceiver
	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	c, f := deliveryClient(t, fs.Config{Endpoint: r.endpoint(t), FactoryOutbox: t.TempDir(), Warn: func(string) {
		close(entered)
		<-release
	}})
	step := fs.Step{Name: "build"}
	job := f.Job("job")
	done := make(chan fs.Batch, 1)
	go func() {
		b, err := job.Codex(t.Context(), step, func(context.Context, []string) (fs.Result, error) {
			return fs.Result{NoCollector: true}, nil
		})
		if err != nil {
			t.Error(err)
		}
		done <- b
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not reach cleanup")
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
	resume()
	if batch := <-done; len(batch.Events) != 2 || batch.Events[1].Observation.Status != "completed" {
		t.Fatal("outcome changed worker end", batch)
	}
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.check(t, winner.status, 3)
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
		if err != nil || len(b.Events)+len(b.Evidence) != 0 {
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
		{Status: "failed", Role: "agent"}, {Status: "failed", StartedAt: start.Add(time.Second)},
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
	in := fs.Observation{Status: "succeeded", Role: "human"}
	if _, err := f.Job("job").Outcome(t.Context(), step, in); err == nil {
		t.Fatal("missing start accepted")
	}
	in.StartedAt = start
	forged := in
	forged.Links = []fs.Link{{Kind: "handoff", Host: "other"}}
	if _, err := f.Job("job").Outcome(t.Context(), step, forged); !errors.Is(err, fs.ErrObservationConflict) {
		t.Fatal("accepted a handoff outside Step", err)
	}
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
				if len(b.Events)+len(b.Evidence) == 1 {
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
