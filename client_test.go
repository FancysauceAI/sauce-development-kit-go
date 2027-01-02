package fancysauce_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestInitAndFactoryDelivery(t *testing.T) {
	const apiKey = "fs_test_offline"
	var calls atomic.Int32
	var original string
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if r.Method != "POST" || r.URL.Path != "/ingest/v1/factory-runs" || r.Header.Get("Authorization") != "Bearer "+apiKey || r.Header.Get("Content-Type") != "application/json" {
			t.Error("unexpected request or missing credentials")
		}
		raw, err := io.ReadAll(r.Body)
		var got fs.Batch
		if err != nil || json.Unmarshal(raw, &got) != nil || strings.Contains(string(raw), apiKey) || len(got.Events) != 2 || len(got.Evidence) != 2 || got.Events[0].IntegrationID != "scheduler" {
			t.Error("unexpected batch")
		}
		if n == 1 {
			original = string(raw)
		} else if string(raw) != original {
			t.Error("manual send changed the original batch")
		}
		if n <= 2 {
			w.WriteHeader(http.StatusNoContent)
		} else {
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	defer receiver.Close()
	sdk, err := fs.Init(fs.Config{APIKey: apiKey, Name: "scheduler", Endpoint: receiver.URL + "/ingest/"})
	if err != nil {
		t.Fatal(err)
	}
	deploy := fs.Deployment{TenantID: "tenant-a", Host: "worker", Namespace: "pool", InstallID: "install-1"}
	factory, err := sdk.Factory(deploy)
	if err != nil {
		t.Fatal(err)
	}
	workers := 0
	batch, err := factory.Job("job").Claude(t.Context(), fs.Step{Name: "build"}, func(_ context.Context, env []string) (fs.Result, error) {
		workers++
		if strings.Contains(strings.Join(env, "\n"), apiKey) {
			t.Fatal("worker received SDK key")
		}
		return fs.Result{SessionID: "session-a", Requests: []fs.Request{{RequestID: "req-a"}}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := sdk.ForceFlush(t.Context()); err != nil || calls.Load() != 1 {
		t.Fatalf("automatic delivery: calls %d, error %v", calls.Load(), err)
	}
	if err := factory.Send(t.Context(), batch); err != nil {
		t.Fatal(err)
	}
	if err := factory.Send(t.Context(), batch); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected rejected batch: %v", err)
	}
	if err := sdk.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 3 || workers != 1 {
		t.Fatal("unexpected retry")
	}
}

func TestInitValidatesConfiguration(t *testing.T) {
	for _, c := range []fs.Config{{}, {APIKey: "test", Endpoint: "http://example.com"}, {APIKey: "test", Endpoint: "https://example.com/?query"}} {
		if _, err := fs.Init(c); err == nil {
			t.Error("accepted invalid config")
		}
	}
	sdk, err := fs.Init(fs.Config{APIKey: "fs_test_offline"})
	if err != nil {
		t.Fatal(err)
	}
	d := fs.Deployment{TenantID: "tenant-a", Host: "worker", Namespace: "pool", InstallID: "install-1"}
	if _, err := sdk.Factory(d); err == nil {
		t.Error("missing integration")
	}
	d.IntegrationID = "scheduler"
	if _, err := sdk.Factory(d); err != nil {
		t.Fatal(err)
	}
}

func TestDisableFactoryAttribution(t *testing.T) {
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected factory delivery to %s", r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer receiver.Close()
	dir := filepath.Join(t.TempDir(), "outbox")
	c, err := fs.Init(fs.Config{APIKey: "fs_test", Endpoint: receiver.URL, DisableFactoryAttribution: true, FactoryOutbox: dir})
	if err != nil {
		t.Fatal(err)
	}
	f, err := c.Factory(fs.Deployment{})
	if err != nil {
		t.Fatal(err)
	}
	var expired fs.Job
	calls := 0
	invoke := func(ctx context.Context, env []string) (fs.Result, error) {
		calls++
		if env != nil || ctx != t.Context() {
			t.Fatal("worker received factory metadata or a different context")
		}
		return fs.Result{SessionID: "session", Requests: []fs.Request{{RequestID: "req"}}}, context.DeadlineExceeded
	}
	err = f.Run("", func(j fs.Job) error {
		expired = j
		for _, run := range []func(context.Context, fs.Step, fs.Invoke) (fs.Batch, error){j.Claude, j.Codex} {
			b, err := run(t.Context(), fs.Step{}, invoke)
			if err != context.DeadlineExceeded || len(b.Events)+len(b.Evidence) != 0 {
				t.Fatalf("unexpected batch %v or error %v", b, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := expired.Claude(t.Context(), fs.Step{}, invoke); err == nil {
		t.Fatal("accepted expired job")
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := f.Job("").Codex(cancelled, fs.Step{}, invoke); err != context.Canceled {
		t.Fatal("ignored cancellation")
	}
	if err := f.Send(t.Context(), fs.Batch{Events: []fs.Event{{EventKey: "prior"}}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("disabled client created an outbox")
	}
	if _, err := f.Job("").Claude(t.Context(), fs.Step{}, invoke); err == nil || calls != 2 {
		t.Fatalf("worker calls %d, error after shutdown %v", calls, err)
	}
}
