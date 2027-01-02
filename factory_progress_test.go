package fancysauce_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

// The receiver joins observations for one step and attempt in any order.
func joinStep(t *testing.T, events []fs.Event) fs.Observation {
	t.Helper()
	o := events[0].Observation
	o.Links = slices.Clone(o.Links)
	for _, e := range events[1:] {
		v := e.Observation
		if o.JobID != v.JobID || o.StepID != v.StepID || o.Attempt != v.Attempt || o.Role != "" && v.Role != "" && o.Role != v.Role || o.ParentStepID != v.ParentStepID {
			t.Fatal("incompatible observations")
		}
		if o.SessionID == "" {
			o.SessionID = v.SessionID
		} else if v.SessionID != "" && v.SessionID != o.SessionID {
			t.Fatal("conflicting sessions")
		}
		if o.Role == "" {
			o.Role = v.Role
		}
		if !v.StartedAt.IsZero() && (o.StartedAt.IsZero() || v.StartedAt.Before(o.StartedAt)) {
			o.StartedAt = v.StartedAt
		}
		if v.EndedAt.After(o.EndedAt) {
			o.EndedAt = v.EndedAt
		}
		switch v.Status {
		case "running":
		case "completed":
			if o.Status == "running" {
				o.Status = v.Status
			}
		default:
			if o.Status != "running" && o.Status != "completed" && o.Status != v.Status {
				o.Status = "unknown"
			} else {
				o.Status = v.Status
			}
		}
		for _, l := range v.Links {
			if !slices.Contains(o.Links, l) {
				o.Links = append(o.Links, l)
			}
		}
	}
	return o
}

func TestProgressJoin(t *testing.T) {
	job := client(t, "worker").Job("job")
	seen := map[string]bool{}
	for i, tc := range []struct {
		status string
		err    error
	}{{"completed", nil}, {"failed", errors.New("worker failed")}, {"cancelled", context.Canceled}} {
		step := fs.Step{Name: "build", Attempt: i + 1, ParentStepID: "plan/1", Handoff: &fs.Handoff{IntegrationID: "scheduler", Host: "other", ExecutionID: "parent"}}
		var expired context.Context
		b, err := job.Claude(t.Context(), step, func(ctx context.Context, _ []string) (fs.Result, error) {
			expired = ctx
			r := fs.Result{SessionID: "session"}
			fs.ReportProgress(ctx, r)
			fs.ReportProgress(ctx, r)
			return r, tc.err
		})
		fs.ReportProgress(expired, fs.Result{SessionID: "late"})
		if err != tc.err || len(b.Events) != 3 {
			t.Fatal(err, b)
		}
		for _, e := range b.Events {
			if seen[e.EventKey] {
				t.Fatal("reused event key")
			}
			seen[e.EventKey] = true
		}
		final := b.Events[2].Observation
		if final.Status != tc.status || len(final.Links) != 1 || final.SessionID != "session" || b.Events[1].Observation.SessionID != "session" || b.Events[0].Observation.SessionID != "" || b.Events[0].Observation.Status != "running" || !b.Events[0].Observation.EndedAt.IsZero() || final.EndedAt.IsZero() {
			t.Fatal(final)
		}
		slices.Reverse(b.Events)
		if got := joinStep(t, b.Events); !reflect.DeepEqual(got, final) {
			t.Fatal("joined step differs from final", got, final)
		}
	}
}

func TestHangingReceiverAndMidStepShutdown(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	dir := t.TempDir()
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		close(started)
		<-release
		w.WriteHeader(204)
	})
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint, FactoryOutbox: dir})
	done := make(chan fs.Batch, 1)
	go func() {
		b, _ := f.Job("job").Claude(t.Context(), fs.Step{Name: "build"}, func(ctx context.Context, _ []string) (fs.Result, error) {
			<-started
			stopped, cancel := context.WithCancel(ctx)
			cancel()
			if !errors.Is(c.Shutdown(stopped), context.Canceled) {
				t.Error("shutdown did not cancel")
			}
			return fs.Result{}, nil
		})
		done <- b
	}()
	select {
	case b := <-done:
		if len(b.Events) != 2 {
			t.Fatal("lost final event")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("receiver blocked worker")
	}
	dir = batchDir(t, dir)
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 2 {
		t.Fatal("missing durable events", err)
	}
	for _, file := range files {
		var v struct{ Batch fs.Batch }
		data, err := os.ReadFile(dir + "/" + file.Name())
		if err != nil || json.Unmarshal(data, &v) != nil || len(v.Batch.Events) != 1 {
			t.Fatal("invalid outbox file", err)
		}
	}
}
