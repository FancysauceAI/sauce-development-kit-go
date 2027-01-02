//go:build go1.25

package fancysauce

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"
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
