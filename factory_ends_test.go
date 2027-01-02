package fancysauce_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestAgentEndConflict(t *testing.T) {
	job := client(t, "worker").Job("job")
	run := func(context.Context, []string) (fs.Result, error) { return fs.Result{}, nil }
	step := fs.Step{Name: "build"}
	b, err := job.Claude(t.Context(), step, run)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := job.Codex(t.Context(), step, func(context.Context, []string) (fs.Result, error) {
		t.Fatal("started an already finished attempt")
		return fs.Result{}, nil
	}); !errors.Is(err, fs.ErrObservationConflict) {
		t.Fatal("second agent overwrote agent end", err)
	}
	obs := b.Events[1].Observation
	obs.Status = "failed"
	if _, err := job.Observe(t.Context(), step, obs); !errors.Is(err, fs.ErrObservationConflict) {
		t.Error("observation overwrote agent end", err)
	}
	step.Attempt = 2
	if _, err := job.Observe(t.Context(), step, obs); err != nil {
		t.Fatal(err)
	}
	if _, err := job.Codex(t.Context(), step, run); !errors.Is(err, fs.ErrObservationConflict) {
		t.Error("agent overwrote observation", err)
	}
}

func TestAgentEndAfterRestart(t *testing.T) {
	var stored atomic.Value
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		for _, event := range b.Events {
			if event.Observation.Status == "completed" {
				stored.Store(event.EventKey)
			}
			if event.Observation.Status == "failed" && stored.Load() == event.EventKey {
				w.WriteHeader(409)
				fmt.Fprintf(w, `{"conflicts":[{"integrationId":"scheduler","host":"worker","jobId":"job","eventKey":%q,"recordType":"event"}]}`, event.EventKey)
				return
			}
		}
		w.WriteHeader(204)
	})
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint})
	step := fs.Step{Name: "build", LaunchID: "saved"}
	b, err := f.Job("job").Claude(t.Context(), step, func(context.Context, []string) (fs.Result, error) { return fs.Result{}, nil })
	if err != nil || c.Shutdown(t.Context()) != nil {
		t.Fatal("agent end not delivered", err)
	}
	next, f := deliveryClient(t, fs.Config{Endpoint: endpoint})
	obs := b.Events[1].Observation
	obs.Status = "failed"
	if _, err := f.Job("job").Observe(t.Context(), step, obs); err != nil {
		t.Fatal(err)
	}
	var conflict *fs.HTTPError
	if err := next.ForceFlush(t.Context()); !errors.As(err, &conflict) || conflict.StatusCode != 409 {
		t.Fatal("receiver missed conflicting recovery", err)
	}
}

func TestCorrectRejectedEnd(t *testing.T) {
	var received atomic.Bool
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		if b.Events[0].Observation.Status == "failed" {
			w.WriteHeader(400)
			return
		}
		received.Store(true)
		w.WriteHeader(204)
	})
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint})
	job := f.Job("job")
	step := fs.Step{Name: "wait"}
	obs := fs.Observation{Role: "human", Status: "failed", StartedAt: time.Unix(1, 0), EndedAt: time.Unix(2, 0)}
	if _, err := job.Observe(t.Context(), step, obs); err != nil {
		t.Fatal(err)
	}
	if c.ForceFlush(t.Context()) == nil {
		t.Fatal("expected receiver rejection")
	}
	obs.Status = "completed"
	if _, err := job.Observe(t.Context(), step, obs); err != nil {
		t.Fatal("rejected record blocked correction", err)
	}
	_ = c.ForceFlush(t.Context())
	if !received.Load() {
		t.Fatal("correction never delivered")
	}
}

func TestNilFactoryIsClosed(t *testing.T) {
	var f *fs.Factory
	called := false
	run := func(context.Context, []string) (fs.Result, error) { called = true; return fs.Result{}, nil }
	if _, err := f.Job("").Claude(t.Context(), fs.Step{}, run); err == nil || called {
		t.Fatal("nil factory invoked one-off")
	}
	if _, err := (fs.Job{}).Claude(t.Context(), fs.Step{}, run); err != nil || !called {
		t.Fatal("zero job failed")
	}
}

func TestRecentEndLimit(t *testing.T) {
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) { w.WriteHeader(204) })
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint})
	job := f.Job("job")
	obs := fs.Observation{Role: "script", Status: "succeeded", StartedAt: time.Unix(1, 0), EndedAt: time.Unix(2, 0)}
	record := func(n int) error {
		_, err := job.Observe(t.Context(), fs.Step{Name: "work", Attempt: n}, obs)
		return err
	}
	for n := 1; n <= 4097; n++ {
		if err := record(n); err != nil {
			t.Fatal(err)
		}
		if n%250 == 0 {
			if err := c.ForceFlush(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
	}
	obs.Status = "failed"
	if !errors.Is(record(4097), fs.ErrObservationConflict) {
		t.Fatal("recent attempt forgotten")
	}
	if err := record(1); err != nil {
		t.Fatal("old attempt never evicted", err)
	}
}

func TestObservedEndDuringAgentRun(t *testing.T) {
	job := client(t, "worker").Job("job")
	step := fs.Step{Name: "build"}
	b, err := job.Claude(t.Context(), step, func(ctx context.Context, _ []string) (fs.Result, error) {
		_, err := job.Observe(ctx, step, fs.Observation{Role: "agent", Status: "failed", StartedAt: time.Unix(1, 0), EndedAt: time.Unix(2, 0)})
		if err != nil {
			t.Fatal(err)
		}
		return fs.Result{}, nil
	})
	if !errors.Is(err, fs.ErrObservationConflict) || len(b.Events) != 1 || b.Events[0].Observation.Status != "running" {
		t.Fatal("queued a conflicting agent end", err)
	}
}
