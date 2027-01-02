package fancysauce_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestFactoryIdle(t *testing.T) {
	dir := t.TempDir()
	before := runtime.NumGoroutine()
	for _, path := range []string{"", dir} {
		deliveryClient(t, fs.Config{Endpoint: "http://127.0.0.1", FactoryOutbox: path})
	}
	if n := runtime.NumGoroutine(); n > before {
		t.Fatalf("idle clients started %d goroutines", n-before)
	}
}

func TestFactoryShutdownCancelsRequest(t *testing.T) {
	started, stopped, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		close(started)
		select {
		case <-r.Context().Done():
			close(stopped)
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release)
	c, f := deliveryClient(t, fs.Config{Endpoint: server.URL})
	runStep(t, f, "job")
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("missing request")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("sender left request running")
	}
}

func TestFactoryShutdownBlockedWarning(t *testing.T) {
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) { w.WriteHeader(503) })
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	block := sync.OnceFunc(func() { close(started); <-release })
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint, Warn: func(string) { block() }})
	runStep(t, f, "job")
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("no retry warning")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	result := make(chan error, 1)
	go func() { result <- c.Shutdown(ctx) }()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown waited on Warn after cancellation")
	}
}

func TestFactoryReentrantShutdown(t *testing.T) {
	wait := &waitingContext{Context: t.Context(), waiting: make(chan struct{})}
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		<-wait.waiting
		w.WriteHeader(403)
	})
	var c *fs.Client
	nested := make(chan error, 1)
	warn := func(string) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		nested <- c.Shutdown(ctx)
	}
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint, Warn: warn})
	runStep(t, f, "job")
	result := make(chan error, 1)
	go func() { result <- c.Shutdown(wait) }()
	select {
	case err := <-nested:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("reentrant shutdown ignored its context")
	}
	if err := <-result; err == nil {
		t.Fatal("lost authorization error")
	}
}

func TestFactoryRepeatedShutdown(t *testing.T) {
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) { w.WriteHeader(403) })
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint})
	runStep(t, f, "job")
	first := c.Shutdown(t.Context())
	if first == nil {
		t.Fatal("expected authorization error")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for range 64 {
		if err := c.Shutdown(ctx); err != first {
			t.Fatalf("completed shutdown returned %v, want %v", err, first)
		}
	}
}
