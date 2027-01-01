//go:build go1.25

package fancysauce

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"
)

// Virtual time lets the real sender exhaust several backoff intervals.
func TestFactoryRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		warnings, workers := 0, 0
		c, err := Init(Config{APIKey: "fs_test", Name: "scheduler", Warn: func(string) { warnings++ }})
		if err != nil {
			t.Fatal(err)
		}
		var delays []time.Duration
		var last time.Time
		c.factory.send = func(context.Context, string, []byte, bool) (*http.Response, error) {
			if !last.IsZero() {
				delays = append(delays, time.Since(last))
			}
			last = time.Now()
			w := httptest.NewRecorder()
			switch len(delays) {
			case 0:
				return nil, errors.New("connection lost")
			case 1:
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(503)
			case 2:
				w.Header().Set("Retry-After", "9")
				w.WriteHeader(429)
			case 3:
				w.WriteHeader(409)
				w.WriteString(`{"conflicts":[`)
			case 4:
				w.WriteHeader(409)
				res := w.Result()
				res.Body = io.NopCloser(iotest.ErrReader(io.ErrUnexpectedEOF))
				return res, nil
			default:
				w.WriteHeader(204)
			}
			return w.Result(), nil
		}
		f, err := c.Factory(Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool", InstallID: "install"})
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.Job("job").Claude(t.Context(), Step{Name: "build"}, func(context.Context, []string) (Result, error) {
			workers++
			return Result{}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Shutdown(t.Context()); err != nil {
			t.Error(err)
		}
		want := []time.Duration{time.Second, 2 * time.Second, 9 * time.Second, 8 * time.Second, 16 * time.Second}
		if !slices.Equal(delays, want) || workers != 1 || warnings == 0 {
			t.Fatalf("retry delays %v, workers %d, warnings %d", delays, workers, warnings)
		}
	})
}
