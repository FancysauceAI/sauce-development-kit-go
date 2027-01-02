package fancysauce_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestFactoryReceipts(t *testing.T) {
	for _, code := range []int{400, 409, 413} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
				for _, e := range b.Evidence {
					if e.RequestID == "bad" {
						w.WriteHeader(code)
						if code == 409 {
							fmt.Fprintf(w, `{"conflicts":[{"integrationId":"scheduler","host":"worker","jobId":"job","eventKey":%q,"recordType":"evidence"}]}`, e.EventKey)
						}
						return
					}
				}
				w.WriteHeader(204)
			})
			got := make(chan fs.FactoryReceipt, 12)
			c, f := deliveryClient(t, fs.Config{Endpoint: endpoint, FactoryReceipt: func(r fs.FactoryReceipt) { got <- r }})
			b, err := f.Job("job").Claude(t.Context(), fs.Step{Name: "build"}, func(context.Context, []string) (fs.Result, error) {
				return fs.Result{SessionID: "session", Requests: []fs.Request{{RequestID: "a"}, {RequestID: "bad"}, {RequestID: "b"}, {RequestID: "c"}, {RequestID: "d"}, {RequestID: "e"}}}, nil
			})
			if err != nil || c.Shutdown(t.Context()) == nil {
				t.Fatal("expected a delivery error", err)
			}
			want := map[fs.FactoryReceipt]bool{}
			for _, e := range b.Events {
				want[fs.FactoryReceipt{JobID: "job", EventKey: e.EventKey, RecordType: "event", Result: "accepted"}] = true
			}
			for _, e := range b.Evidence {
				result := "accepted"
				if e.RequestID == "bad" {
					result = "dropped"
				}
				want[fs.FactoryReceipt{JobID: "job", EventKey: e.EventKey, RecordType: "evidence", Result: result}] = true
			}
			if len(want) != 9 {
				t.Fatal(len(want))
			}
			for len(want) > 0 {
				select {
				case r := <-got:
					if !want[r] {
						t.Fatalf("wrong or duplicate receipt %+v", r)
					}
					delete(want, r)
				case <-time.After(time.Second):
					t.Fatal("missing receipts", want)
				}
			}
			if len(got) > 0 {
				t.Fatal("extra receipt")
			}
		})
	}
}

func TestFactoryWaitingReceipts(t *testing.T) {
	var calls atomic.Int32
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		if calls.Add(1) == 1 {
			w.WriteHeader(409)
			fmt.Fprintf(w, `{"conflicts":[{"integrationId":"scheduler","host":"worker","jobId":"first","eventKey":%q,"recordType":"event"}]}`, b.Events[0].EventKey)
			return
		}
		w.WriteHeader(403)
	})
	var mu sync.Mutex
	got := map[string]int{}
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint, FactoryReceipt: func(r fs.FactoryReceipt) {
		mu.Lock()
		defer mu.Unlock()
		got[r.JobID+"/"+r.Result]++
	}})
	runStep(t, f, "first")
	if err := c.ForceFlush(t.Context()); err == nil {
		t.Fatal("expected rejection")
	}
	runStep(t, f, "next")
	if err := c.Shutdown(t.Context()); err == nil {
		t.Fatal("expected pause")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 3 || got["first/dropped"] != 1 || got["first/waiting"] != 2 || got["next/waiting"] != 3 {
		t.Fatal(got)
	}
}

func TestReceiptDoesNotBlockWorker(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	var count atomic.Int32
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, _ fs.Batch) { w.WriteHeader(204) })
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint, FactoryReceipt: func(fs.FactoryReceipt) {
		if count.Add(1) == 1 {
			close(started)
			<-release
		}
	}})
	done := make(chan error, 1)
	go func() {
		_, err := f.Job("job").Claude(t.Context(), fs.Step{Name: "build"}, func(ctx context.Context, _ []string) (fs.Result, error) {
			<-started
			fs.ReportProgress(ctx, fs.Result{SessionID: "session"})
			return fs.Result{}, c.ForceFlush(ctx)
		})
		if err == nil {
			err = c.Shutdown(t.Context())
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil || count.Load() != 4 {
			t.Fatal(err, count.Load())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("receipt blocked agent, flush or shutdown")
	}
}

func TestReceiptCanShutdown(t *testing.T) {
	done := make(chan error, 1)
	var c *fs.Client
	var first atomic.Bool
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, _ fs.Batch) { w.WriteHeader(204) })
	var f *fs.Factory
	c, f = deliveryClient(t, fs.Config{Endpoint: endpoint, FactoryReceipt: func(fs.FactoryReceipt) {
		if first.CompareAndSwap(false, true) {
			done <- c.Shutdown(t.Context())
		}
	}})
	runStep(t, f, "job")
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("receipt deadlocked shutdown")
	}
}

func TestShutdownReceiptDeadline(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	var calls atomic.Int32
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, _ fs.Batch) { w.WriteHeader(403) })
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint, FactoryReceipt: func(fs.FactoryReceipt) {
		if calls.Add(1) == 1 {
			close(entered)
		}
		<-release
	}})
	runStep(t, f, "job")
	if err := c.ForceFlush(t.Context()); err == nil {
		t.Fatal("expected pause")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.Shutdown(ctx) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("missing callback")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || calls.Load() != 1 {
			t.Fatal(err, calls.Load())
		}
	case <-time.After(time.Second):
		t.Fatal("blocked receipt exceeded shutdown deadline")
	}
}
