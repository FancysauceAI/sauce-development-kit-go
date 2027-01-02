package fancysauce_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func factoryReceiver(t *testing.T, handle func(http.ResponseWriter, fs.Batch)) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		var batch struct {
			fs.Batch
			Evidence json.RawMessage
		}
		if err != nil || json.Unmarshal(data, &batch) != nil || r.URL.Path != "/v1/factory-runs" ||
			len(data) > 512<<10 || len(batch.Events) > 250 ||
			string(batch.Evidence) != "[]" || strings.Contains(string(data), "original_session") || len(batch.Events) == 0 {
			t.Errorf("invalid request to %s (%d bytes)", r.URL.Path, len(data))
			w.WriteHeader(403)
			return
		}
		handle(w, batch.Batch)
	}))
	t.Cleanup(server.Close)
	return server.URL
}

func deliveryClient(t *testing.T, cfg fs.Config) (*fs.Client, *fs.Factory) {
	t.Helper()
	cfg.APIKey, cfg.Name = "fs_test_delivery", "scheduler"
	c, err := fs.Init(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Shutdown(t.Context()) })
	f, err := c.Factory(fs.Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool"})
	if err != nil {
		t.Fatal(err)
	}
	return c, f
}

func runStep(t *testing.T, f *fs.Factory, job string) {
	t.Helper()
	_, err := f.Job(job).Claude(t.Context(), fs.Step{Name: "build"}, func(context.Context, []string) (fs.Result, error) {
		return fs.Result{}, nil
	})
	if err != nil {
		t.Error(err)
	}
}

func TestFactoryBatchSnapshot(t *testing.T) {
	var attempts atomic.Int32
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		if len(b.Events) != 2 || len(b.Events[1].Observation.Links) != 1 || b.Events[1].Observation.Links[0].Host != "other" || b.Events[1].Observation.SessionID != "session" {
			t.Error("queued batch changed")
		}
		attempts.Add(1)
		w.WriteHeader(204)
	})
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint})
	workers := 0
	b, err := f.Job("job").Claude(t.Context(), fs.Step{Name: "build", Handoff: &fs.Handoff{Host: "other", IntegrationID: "upstream", ExecutionID: "parent"}}, func(context.Context, []string) (fs.Result, error) {
		workers++
		return fs.Result{SessionID: "session"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	b.Events[1].Observation.Links[0].Host = "changed"
	b.Events[1].Observation.SessionID = "changed"
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := c.ForceFlush(ctx); err != nil || attempts.Load() != 1 || workers != 1 {
		t.Fatalf("flush %v, attempts %d, workers %d", err, attempts.Load(), workers)
	}
}

func TestFactoryWorkerErrors(t *testing.T) {
	var statuses sync.Map
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		for _, event := range b.Events {
			statuses.Store(event.Observation.JobID, event.Observation.Status)
		}
		w.WriteHeader(204)
	})
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint})
	failed := errors.New("worker failed")
	b, err := f.Job("a").Claude(t.Context(), fs.Step{Name: "build"}, func(context.Context, []string) (fs.Result, error) {
		return fs.Result{}, failed
	})
	if err != failed || len(b.Events) != 2 {
		t.Fatal("lost worker result", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b, err = f.Job("b").Codex(ctx, fs.Step{Name: "review"}, func(context.Context, []string) (fs.Result, error) {
		cancel()
		return fs.Result{}, ctx.Err()
	})
	if err != context.Canceled || len(b.Events) != 2 {
		t.Fatal("lost cancellation", err)
	}
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	for job, want := range map[string]string{"a": "failed", "b": "cancelled"} {
		if got, _ := statuses.Load(job); got != want {
			t.Errorf("job %s: status %v, want %s", job, got, want)
		}
	}
}

func TestFactoryRejections(t *testing.T) {
	for _, status := range []int{400, 409, 413} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			var warned atomic.Bool
			var mu sync.Mutex
			var accepted []string
			endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
				if status == 413 && len(b.Events) > 1 {
					w.WriteHeader(413)
					return
				}
				for _, e := range b.Events {
					if e.Observation.Status == "running" && e.Observation.SessionID != "" && status != 413 {
						w.WriteHeader(status)
						if status == 409 {
							fmt.Fprintf(w, `{"conflicts":[{"integrationId":"scheduler","host":"worker","jobId":"job","eventKey":%q,"recordType":"event"}]}`, e.EventKey)
						}
						return
					}
				}
				mu.Lock()
				defer mu.Unlock()
				for _, e := range b.Events {
					accepted = append(accepted, e.Observation.Status+e.Observation.SessionID)
				}
				w.WriteHeader(204)
			})
			c, f := deliveryClient(t, fs.Config{Endpoint: endpoint, Warn: func(string) { warned.Store(true) }})
			_, err := f.Job("job").Claude(t.Context(), fs.Step{Name: "build"}, func(ctx context.Context, _ []string) (fs.Result, error) {
				fs.ReportProgress(ctx, fs.Result{SessionID: "session"})
				return fs.Result{}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			flush, shutdown := c.ForceFlush(t.Context()), c.Shutdown(t.Context())
			want := []string{"running", "completedsession"}
			if status == 413 {
				want = append(want, "runningsession")
				if flush != nil || shutdown != nil {
					t.Fatal(flush, shutdown)
				}
			} else if !warned.Load() || flush == nil || shutdown == nil {
				t.Fatal("silent record loss")
			}
			mu.Lock()
			defer mu.Unlock()
			slices.Sort(accepted)
			slices.Sort(want)
			if !slices.Equal(accepted, want) {
				t.Fatalf("accepted %v, want %v", accepted, want)
			}
		})
	}
}

// Signal when a flush begins waiting for cancellation.
type waitingContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (ctx *waitingContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.waiting) })
	return ctx.Context.Done()
}

func TestFactoryFlushBoundary(t *testing.T) {
	first, second := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(first) })
	defer release()
	finish := sync.OnceFunc(func() { close(second) })
	defer finish()
	var received atomic.Int32
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		if received.Add(int32(len(b.Events))) == 2 {
			<-first
		} else {
			<-second
		}
		w.WriteHeader(204)
	})
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint})
	runStep(t, f, "first")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	flush := func(parent context.Context) <-chan error {
		t.Helper()
		wait := &waitingContext{Context: parent, waiting: make(chan struct{})}
		result := make(chan error, 1)
		go func() { result <- c.ForceFlush(wait) }()
		select {
		case <-wait.waiting:
		case err := <-result:
			t.Fatalf("flush ended before delivery: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("flush ignored context")
		}
		return result
	}
	interrupted := flush(ctx)
	cancel()
	if err := <-interrupted; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	boundary := flush(t.Context())
	runStep(t, f, "second")
	release()
	select {
	case err := <-boundary:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("later job blocked earlier flush")
	}
	finish()
	if err := c.Shutdown(t.Context()); err != nil || received.Load() != 4 {
		t.Fatal("flush cancellation lost a job", err)
	}
}

func TestFactoryConcurrentJobsAndOverflow(t *testing.T) {
	t.Run("memory", func(t *testing.T) { checkOverflow(t, "") })
	t.Run("failed outbox", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
		checkOverflow(t, path)
	})
}

func checkOverflow(t *testing.T, dir string) {
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var calls atomic.Int32
	var jobs sync.Map
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
		for _, e := range b.Events {
			if _, dup := jobs.LoadOrStore(e.Observation.JobID+"/"+e.Observation.Status, true); dup {
				t.Error("duplicate job")
			}
		}
		w.WriteHeader(204)
	})
	var warned atomic.Bool
	var dropped atomic.Int32
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint, FactoryOutbox: dir, FactoryReceipt: func(r fs.FactoryReceipt) {
		if r.Result == "dropped" {
			if r.JobID != "oldest" {
				t.Errorf("wrong eviction receipt %v", r)
			}
			dropped.Add(1)
		}
	}, Warn: func(msg string) {
		if strings.Contains(msg, "queue full") {
			warned.Store(true)
		}
	}})
	runStep(t, f, "active")
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("no background delivery")
	}
	runStep(t, f, "oldest")
	var wg sync.WaitGroup
	for i := range 256 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runStep(t, f, strconv.Itoa(i))
		}()
	}
	wg.Wait()
	unblock()
	if err := c.Shutdown(t.Context()); err == nil || !warned.Load() {
		t.Fatal("silent overflow")
	}
	if _, ok := jobs.Load("oldest/running"); ok || calls.Load() > 6 || dropped.Load() != 2 {
		t.Fatal("wrong eviction order or missing coalescing", calls.Load())
	}
	for i := range 256 {
		if _, ok := jobs.Load(strconv.Itoa(i) + "/completed"); !ok {
			t.Fatalf("lost job %d", i)
		}
	}
}

func TestFactoryRequestLimits(t *testing.T) {
	var count atomic.Int32
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		count.Add(int32(len(b.Events)))
		w.WriteHeader(204)
	})
	c, _ := deliveryClient(t, fs.Config{Endpoint: endpoint})
	long := strings.Repeat("x", 256)
	f, err := c.Factory(fs.Deployment{TenantID: long, IntegrationID: long, Host: long, Namespace: "pool"})
	if err != nil {
		t.Fatal(err)
	}
	id := long[:128]
	// Force splitting by both event count and encoded bytes.
	step := fs.Step{Name: id, ParentStepID: long, Handoff: &fs.Handoff{IntegrationID: long, Host: long, ExecutionID: long}}
	for i := range 501 {
		step.Attempt = i + 1
		if _, err := f.Job(id).Observe(t.Context(), step, fs.Observation{Role: id, Status: "running", StartedAt: time.Now(), SessionID: long}); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Shutdown(t.Context()); err != nil || count.Load() != 501 {
		t.Fatal("lost events", count.Load(), err)
	}
}
