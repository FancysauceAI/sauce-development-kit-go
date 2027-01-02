//go:build go1.25

package fancysauce

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"
	"time"
)

func TestFactoryShutdownWarning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		warnings := make(chan string, 3)
		receipts := make(chan FactoryReceipt, 4)
		c, err := Init(Config{APIKey: "fs_test", Name: "scheduler", FactoryReceipt: func(r FactoryReceipt) { receipts <- r }, Warn: func(msg string) { warnings <- msg }})
		if err != nil {
			t.Fatal(err)
		}
		// Hold the response until after Shutdown to exercise late diagnostics.
		started, release := make(chan struct{}), make(chan struct{})
		c.factory.send = func(context.Context, string, []byte, bool) (*http.Response, error) {
			close(started)
			<-release
			return &http.Response{StatusCode: 403, Body: http.NoBody}, nil
		}
		f, err := c.Factory(Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool", InstallID: "install"})
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.Job("job").Claude(t.Context(), Step{Name: "build"}, func(context.Context, []string) (Result, error) {
			return Result{}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		<-started
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := c.Shutdown(ctx); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		select {
		case msg := <-warnings:
			if msg != "shutdown interrupted factory delivery" {
				t.Errorf("unexpected warning %q", msg)
			}
		default:
			t.Error("missing interruption warning before Shutdown returned")
		}
		if len(receipts) != 3 {
			t.Fatalf("got %d shutdown receipts", len(receipts))
		}
		close(receipts)
		for r := range receipts {
			if r.Result != "waiting" {
				t.Error(r)
			}
		}

		close(release)
		synctest.Wait()
		close(warnings)
		for msg := range warnings {
			t.Errorf("warning after Shutdown returned: %q", msg)
		}
	})
}

func TestFactoryShutdownOutageReceipts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		receipts := make(chan FactoryReceipt, 8)
		c, err := Init(Config{APIKey: "fs_test", Name: "scheduler", FactoryReceipt: func(r FactoryReceipt) { receipts <- r }})
		if err != nil {
			t.Fatal(err)
		}
		c.factory.send = func(context.Context, string, []byte, bool) (*http.Response, error) {
			return &http.Response{StatusCode: 503, Body: http.NoBody}, nil
		}
		f, err := c.Factory(Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool", InstallID: "install"})
		if err != nil {
			t.Fatal(err)
		}
		b, err := f.Job("job").Claude(t.Context(), Step{Name: "build"}, func(context.Context, []string) (Result, error) {
			return Result{SessionID: "session", Requests: []Request{{RequestID: "a"}, {RequestID: "b"}, {RequestID: "c"}, {RequestID: "d"}}}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		start := time.Now()
		if err := c.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 400*time.Millisecond {
			t.Fatal("unexpected shutdown", err, time.Since(start))
		}
		want := map[string]bool{}
		for _, e := range b.Events {
			want[e.EventKey] = true
		}
		for _, e := range b.Evidence {
			want[e.EventKey] = true
		}
		close(receipts)
		for r := range receipts {
			if r.Result != "waiting" || !want[r.EventKey] {
				t.Fatal(r)
			}
			delete(want, r.EventKey)
		}
		if len(want) != 0 {
			t.Fatal("missing waiting receipts", len(want))
		}
	})
}

func TestFactoryShutdownWaitsForLastReceipt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		n := 0
		c, err := Init(Config{APIKey: "fs_test", Name: "scheduler", FactoryReceipt: func(FactoryReceipt) {
			n++
			if n == 3 {
				close(entered)
				<-release
			}
		}})
		if err != nil {
			t.Fatal(err)
		}
		c.factory.send = func(context.Context, string, []byte, bool) (*http.Response, error) {
			return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
		}
		f, err := c.Factory(Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool", InstallID: "install"})
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.Job("job").Claude(t.Context(), Step{Name: "build"}, func(context.Context, []string) (Result, error) { return Result{}, nil })
		if err != nil {
			t.Fatal(err)
		}
		<-entered
		done := make(chan error, 1)
		go func() { done <- c.Shutdown(t.Context()) }()
		synctest.Wait()
		select {
		case <-done:
			close(release)
			t.Fatal("shutdown returned while the last callback was running")
		default:
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
