package fancysauce_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

// Platforms without directory locks keep using the flat outbox.
func batchDir(t *testing.T, dir string) string {
	t.Helper()
	dirs, err := filepath.Glob(filepath.Join(dir, ".client-*"))
	if err != nil || len(dirs) > 1 {
		t.Fatal("unexpected outbox owners", err)
	}
	if len(dirs) == 1 {
		return dirs[0]
	}
	return dir
}

func TestFactoryOutboxRestart(t *testing.T) {
	for _, status := range []int{401, 403} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "outbox")
			var calls, accepted atomic.Int32
			var warned atomic.Bool
			endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
				if calls.Add(1) == 1 {
					w.WriteHeader(status)
					return
				}
				accepted.Add(int32(len(b.Events)))
				w.WriteHeader(204)
			})
			cfg := fs.Config{Endpoint: endpoint, FactoryOutbox: dir, Warn: func(string) { warned.Store(true) }}
			c, f := deliveryClient(t, cfg)
			pending := batchDir(t, dir)
			runStep(t, f, "first")
			info, err := os.Stat(dir)
			if err != nil || (runtime.GOOS != "windows" && info.Mode().Perm() != 0700) {
				t.Fatal("expected private outbox", err)
			}
			files, err := os.ReadDir(pending)
			if err != nil || len(files) != 2 {
				t.Fatal("missing batch on return", err)
			}
			info, err = files[0].Info()
			if err != nil || (runtime.GOOS != "windows" && info.Mode().Perm() != 0600) {
				t.Fatal("expected private file", err)
			}
			data, err := os.ReadFile(filepath.Join(pending, files[0].Name()))
			if err != nil || bytes.Contains(data, []byte("fs_test_delivery")) || !bytes.Contains(data, []byte(endpoint)) {
				t.Fatal("invalid persisted batch", err)
			}
			var failure *fs.HTTPError
			if err := c.ForceFlush(t.Context()); !errors.As(err, &failure) || failure.StatusCode != status || !warned.Load() {
				t.Fatalf("expected HTTP %d and warning, got %v", status, err)
			}
			second, err := c.Factory(fs.Deployment{TenantID: "tenant", Host: "another", Namespace: "pool", InstallID: "install"})
			if err != nil {
				t.Fatal(err)
			}
			runStep(t, second, "second")
			if err := c.Shutdown(t.Context()); err == nil || calls.Load() != 1 {
				t.Fatal("sender did not pause", err)
			}
			other := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
				t.Error("replayed to wrong endpoint")
				w.WriteHeader(204)
			})
			for _, skip := range []fs.Config{
				{Endpoint: other, FactoryOutbox: dir},
				{Endpoint: endpoint, FactoryOutbox: dir, DisableFactoryAttribution: true},
			} {
				c, _ = deliveryClient(t, skip)
				if err := c.Shutdown(t.Context()); err != nil || calls.Load() != 1 {
					t.Fatal("unexpected replay", err)
				}
			}
			c, _ = deliveryClient(t, cfg)
			if err := c.Shutdown(t.Context()); err != nil || accepted.Load() != 4 {
				t.Fatal("restart lost batches", err)
			}
			if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
				t.Fatal("completed files left behind", err)
			}
		})
	}
}

func TestFactoryPartialRestart(t *testing.T) {
	var calls atomic.Int32
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		switch calls.Add(1) {
		case 1:
			w.WriteHeader(409)
			fmt.Fprintf(w, `{"conflicts":[{"integrationId":"scheduler","host":"worker","jobId":"job","eventKey":%q,"recordType":"event"}]}`, b.Events[0].EventKey)
		case 2:
			w.WriteHeader(403)
		default:
			if len(b.Events) != 1 || b.Events[0].Observation.Status != "completed" || len(b.Evidence) != 1 {
				t.Error("replayed a dropped event or lost evidence")
			}
			w.WriteHeader(204)
		}
	})
	cfg := fs.Config{Endpoint: endpoint, FactoryOutbox: t.TempDir()}
	c, f := deliveryClient(t, cfg)
	runStep(t, f, "job")
	if err := c.Shutdown(t.Context()); err == nil || calls.Load() != 2 {
		t.Fatal("expected partial rejection", err)
	}
	c, _ = deliveryClient(t, cfg)
	if err := c.Shutdown(t.Context()); err != nil || calls.Load() != 3 {
		t.Fatal("missing replay", err)
	}
}

func TestFactoryInterruptedRetry(t *testing.T) {
	for _, network := range []bool{true, false} {
		t.Run(fmt.Sprintf("network=%t", network), func(t *testing.T) {
			var calls atomic.Int32
			endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
				if calls.Add(1) == 1 {
					if network {
						panic(http.ErrAbortHandler)
					}
					w.Header().Set("Retry-After", "3600")
					w.WriteHeader(503)
					return
				}
				w.WriteHeader(204)
			})
			warned := make(chan struct{})
			notify := sync.OnceFunc(func() { close(warned) })
			cfg := fs.Config{Endpoint: endpoint, FactoryOutbox: t.TempDir(), Warn: func(string) { notify() }}
			c, f := deliveryClient(t, cfg)
			runStep(t, f, "job")
			select {
			case <-warned:
			case <-time.After(2 * time.Second):
				t.Fatal("expected retry warning")
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err := c.Shutdown(ctx); !errors.Is(err, context.Canceled) || calls.Load() != 1 {
				t.Fatal("shutdown did not interrupt retry", err)
			}
			c, _ = deliveryClient(t, cfg)
			if err := c.Shutdown(t.Context()); err != nil || calls.Load() != 2 {
				t.Fatal("missing replay", err)
			}
		})
	}
}

func TestFactoryOutboxWriteFailure(t *testing.T) {
	var sent atomic.Bool
	var warnings atomic.Int32
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		sent.Store(true)
		w.WriteHeader(204)
	})
	dir := filepath.Join(t.TempDir(), "outbox")
	cfg := fs.Config{Endpoint: endpoint, FactoryOutbox: dir, Warn: func(string) { warnings.Add(1) }}
	if err := os.WriteFile(dir, nil, 0600); err != nil {
		t.Fatal(err)
	}
	c, f := deliveryClient(t, cfg)
	runStep(t, f, "job")
	if err := c.Shutdown(t.Context()); err == nil || !sent.Load() || warnings.Load() != 1 {
		t.Fatal("expected memory fallback and disk error", err)
	}
}
