package fancysauce_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestInitAndFactoryDelivery(t *testing.T) {
	const apiKey = "fs_test_offline"
	var calls atomic.Int32
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if r.Method != "POST" || r.URL.Path != "/ingest/v1/factory-runs" || r.Header.Get("Authorization") != "Bearer "+apiKey || r.Header.Get("Content-Type") != "application/json" {
			t.Error("unexpected request or missing credentials")
		}
		raw, err := io.ReadAll(r.Body)
		var got fs.Batch
		if err != nil || json.Unmarshal(raw, &got) != nil || strings.Contains(string(raw), apiKey) || len(got.Events) != 1 || len(got.Evidence) != 2 || got.Events[0].IntegrationID != "scheduler" {
			t.Error("unexpected batch")
		}
		if n == 1 {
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
	if err != nil || calls.Load() != 0 {
		t.Fatalf("unexpected upload or worker error: %v", err)
	}
	if err := factory.Send(t.Context(), batch); err != nil {
		t.Fatal(err)
	}
	if err := factory.Send(t.Context(), batch); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected rejected batch: %v", err)
	}
	if calls.Load() != 2 || workers != 1 {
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
