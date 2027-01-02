package fancysauce_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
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
		if o.JobID != v.JobID || o.StepID != v.StepID || o.Attempt != v.Attempt || o.Role != v.Role || o.ParentStepID != v.ParentStepID {
			t.Fatal("incompatible observations")
		}
		if v.StartedAt.Before(o.StartedAt) {
			o.StartedAt = v.StartedAt
		}
		if v.EndedAt.After(o.EndedAt) {
			o.EndedAt = v.EndedAt
		}
		if v.Status != "running" {
			o.Status = v.Status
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
			r := fs.Result{SessionID: "session", Requests: []fs.Request{{RequestID: tc.status}}}
			fs.ReportProgress(ctx, r)
			fs.ReportProgress(ctx, r)
			return r, tc.err
		})
		fs.ReportProgress(expired, fs.Result{Requests: []fs.Request{{RequestID: "late"}}})
		if err != tc.err || len(b.Events) != 3 || len(b.Evidence) != 2 {
			t.Fatal(err, b)
		}
		for _, e := range b.Events {
			if seen[e.EventKey] {
				t.Fatal("reused event key")
			}
			seen[e.EventKey] = true
		}
		final := b.Events[2].Observation
		if final.Status != tc.status || len(final.Links) != 2 || b.Events[0].Observation.Status != "running" || !b.Events[0].Observation.EndedAt.IsZero() || final.EndedAt.IsZero() {
			t.Fatal(final)
		}
		slices.Reverse(b.Events)
		if got := joinStep(t, b.Events); !reflect.DeepEqual(got, final) {
			t.Fatal("joined step differs from final", got, final)
		}
	}
}

func TestProgressBurst(t *testing.T) {
	var calls atomic.Int32
	var mu sync.Mutex
	seen := map[string]bool{}
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		calls.Add(1)
		mu.Lock()
		defer mu.Unlock()
		for _, r := range b.Evidence {
			if r.Kind != "request" {
				continue
			}
			if seen[r.RequestID] {
				t.Error("duplicate", r.RequestID)
			}
			seen[r.RequestID] = true
		}
		w.WriteHeader(204)
	})
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint})
	b, err := f.Job("job").Claude(t.Context(), fs.Step{Name: "build"}, func(ctx context.Context, _ []string) (fs.Result, error) {
		fs.ReportProgress(ctx, fs.Result{SessionID: "session"})
		if err := c.ForceFlush(ctx); err != nil {
			return fs.Result{}, err
		}
		for i := range 2000 {
			fs.ReportProgress(ctx, fs.Result{Requests: []fs.Request{{RequestID: fmt.Sprintf("r-%d", i)}}})
		}
		return fs.Result{}, nil
	})
	if err != nil || len(b.Evidence) != 2001 {
		t.Fatal(err, len(b.Evidence))
	}
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	t.Logf("2,000 requests in %d HTTP calls", calls.Load())
	if len(seen) != 2000 || calls.Load() > 11 {
		t.Fatal(len(seen), calls.Load())
	}
}

func TestProgressCrash(t *testing.T) {
	if os.Getenv("FACTORY_CRASH_CHILD") == "1" {
		_, f := deliveryClient(t, fs.Config{Endpoint: os.Getenv("FACTORY_TEST_URL"), FactoryOutbox: os.Getenv("FACTORY_TEST_DIR")})
		_, _ = f.Job("job").Claude(t.Context(), fs.Step{Name: "build"}, func(context.Context, []string) (fs.Result, error) {
			os.Exit(23)
			return fs.Result{}, nil
		})
		t.Fatal("missed worker")
	}
	dir := t.TempDir()
	var restarted atomic.Bool
	var replayed atomic.Int32
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		if !restarted.Load() {
			w.WriteHeader(503)
			return
		}
		if len(b.Events) != 1 || b.Events[0].Observation.Status != "running" || !b.Events[0].Observation.EndedAt.IsZero() || len(b.Evidence) != 1 {
			t.Error("invalid replay", b)
		}
		replayed.Add(1)
		w.WriteHeader(204)
	})
	cmd := exec.Command(os.Args[0], "-test.run=^TestProgressCrash$")
	cmd.Env = append(os.Environ(), "FACTORY_CRASH_CHILD=1", "FACTORY_TEST_URL="+endpoint, "FACTORY_TEST_DIR="+dir)
	if err := cmd.Run(); err == nil || cmd.ProcessState.ExitCode() != 23 {
		t.Fatal(err)
	}
	restarted.Store(true)
	c, _ := deliveryClient(t, fs.Config{Endpoint: endpoint, FactoryOutbox: dir})
	if err := c.Shutdown(t.Context()); err != nil || replayed.Load() != 1 {
		t.Fatal(err, replayed.Load())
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

func TestProgressLateInstallation(t *testing.T) {
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, _ fs.Batch) { w.WriteHeader(204) })
	c, _ := deliveryClient(t, fs.Config{Endpoint: endpoint})
	f, err := c.Factory(fs.Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool"})
	if err != nil {
		t.Fatal(err)
	}
	b, err := f.Job("job").Codex(t.Context(), fs.Step{Name: "review"}, func(ctx context.Context, _ []string) (fs.Result, error) {
		fs.ReportProgress(ctx, fs.Result{SessionID: "thread"})
		fs.ReportProgress(ctx, fs.Result{InstallID: "install"})
		r := fs.Request{TurnID: "turn", ResponseID: "response"}
		fs.ReportProgress(ctx, fs.Result{Requests: []fs.Request{r}})
		if err := c.ForceFlush(ctx); err != nil {
			return fs.Result{}, err
		}
		r.EventUUID = "4ceb4b67-6715-5b3e-f497-cb440068e1b8"
		return fs.Result{SessionID: "thread", Requests: []fs.Request{r}}, nil
	})
	if err != nil || len(b.Events) != 3 || len(b.Evidence) != 2 || b.Evidence[1].EventUUID != "" || b.Evidence[1].SessionID != "thread" || b.Evidence[1].InstallID != "install" {
		t.Fatal("missing or amended live claim", err, b)
	}
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
}
