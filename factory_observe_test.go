package fancysauce_test

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"sync"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestObserveRestart(t *testing.T) {
	var mu sync.Mutex
	var events []fs.Event
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, b.Events...)
		w.WriteHeader(204)
	})
	step := fs.Step{Name: "review", Visit: 2, ParentStepID: "build/1"}
	in := fs.Observation{Role: "human", Status: "running", StartedAt: time.Unix(100, 0)}
	record := func(in fs.Observation) fs.Event {
		t.Helper()
		c, f := deliveryClient(t, fs.Config{Endpoint: endpoint})
		b, err := f.Job("run").Observe(t.Context(), step, in)
		if err != nil || len(b.Events) != 1 {
			t.Fatal(err)
		}
		if err := c.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		return b.Events[0]
	}
	start := record(in)
	in.SessionID = "session"
	session := record(in)
	in.SessionID = ""
	in.EndedAt, in.Status = time.Unix(105, 0), "succeeded"
	end := record(in)
	in.EndedAt = in.EndedAt.In(time.FixedZone("local", 3600))
	replay := record(in)
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(events, []fs.Event{start, session, end, end}) || !reflect.DeepEqual(end, replay) || start.EventKey == end.EventKey || session.EventKey == start.EventKey || session.EventKey == end.EventKey || end.Observation.StepID != "review/2" || end.Observation.Attempt != 1 || end.Observation.ParentStepID != "build/1" || end.Observation.Role != "human" {
		t.Fatal("non-deterministic observations", events)
	}
}

func TestObserveConflicts(t *testing.T) {
	f := client(t, "worker")
	step := fs.Step{Name: "script"}
	observe := func(status string) error {
		_, err := f.Job("run").Observe(t.Context(), step, fs.Observation{Role: "agent", Status: status, StartedAt: time.Unix(5, 0), EndedAt: time.Unix(10, 0)})
		return err
	}
	if observe("unknown") == nil || observe("running") == nil {
		t.Fatal("invalid status or time accepted")
	}
	results := make(chan error, 2)
	for _, status := range []string{"failed", "cancelled"} {
		go func() { results <- observe(status) }()
	}
	a, b := <-results, <-results
	if (a == nil) == (b == nil) || !errors.Is(errors.Join(a, b), fs.ErrObservationConflict) {
		t.Fatal(a, b)
	}
	for i, status := range []string{"completed", "skipped"} {
		step.Attempt = i + 2
		if err := observe(status); err != nil {
			t.Fatal(err)
		}
	}
}

func TestObserveCrashedAgent(t *testing.T) {
	started := make(chan fs.Observation, 1)
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		for _, e := range b.Events {
			if e.Observation.Status == "running" {
				started <- e.Observation
			}
		}
		w.WriteHeader(204)
	})
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint})
	step := fs.Step{Name: "build"}
	func() {
		defer func() {
			if recover() != "crash" {
				t.Fatal("expected interrupted callback")
			}
		}()
		_, _ = f.Job("run").Claude(t.Context(), step, func(context.Context, []string) (fs.Result, error) { panic("crash") })
	}()
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	var obs fs.Observation
	select {
	case obs = <-started:
	default:
		t.Fatal("missing start")
	}
	_, next := deliveryClient(t, fs.Config{Endpoint: endpoint})
	obs.Status, obs.EndedAt = "failed", obs.StartedAt.Add(time.Second)
	b, err := next.Job("run").Observe(t.Context(), step, obs)
	if err != nil || len(b.Events) != 1 || !reflect.DeepEqual(b.Events[0].Observation, obs) {
		t.Fatal("wrong recovered step", err)
	}
}
