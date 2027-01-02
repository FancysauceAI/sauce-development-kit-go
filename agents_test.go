package fancysauce_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func client(t *testing.T, host string) *fs.Factory {
	t.Helper()
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(receiver.Close)
	sdk, err := fs.Init(fs.Config{APIKey: "fs_test_offline", Name: "scheduler", Endpoint: receiver.URL})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sdk.Shutdown(context.Background()) })
	c, err := sdk.Factory(fs.Deployment{TenantID: "tenant-a", Host: host, Namespace: "pool-1", InstallID: "install-1"})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestDeliveryParity(t *testing.T) {
	data, err := os.ReadFile("testdata/adapter.json")
	if err != nil {
		t.Fatal(err)
	}
	var want fs.Batch
	if err := json.Unmarshal(data, &want); err != nil {
		t.Fatal(err)
	}
	job := client(t, "pool-1").Job("job-42")
	upstream := &fs.Handoff{IntegrationID: "dispatch", Host: "pool-0", ExecutionID: "job-41"}
	failed := errors.New("worker failed")
	cases := []struct {
		run     func(context.Context, fs.Step, fs.Invoke) (fs.Batch, error)
		name    string
		attempt int
		launch  string
		result  fs.Result
		err     error
	}{
		{job.Claude, "build", 1, "6384ae4bff653e9a0da658d2aaadfbb0ca12cdb3fdafed1b943844a50bcadd9e", fs.Result{SessionID: "session-a"}, failed},
		{job.Claude, "build", 2, "57bc31028a4aca3b29f27abac09fc2877717963b1ae9e5dafd338b36c5afcba5", fs.Result{SessionID: "session-a", Requests: []fs.Request{{RequestID: "req-b"}}}, nil},
		{job.Codex, "review", 1, "6a6380e25c89efe51fc87c924341ee6d66da1b5745ef78e75cdf162343c28d94", fs.Result{SessionID: "thread-c", Requests: []fs.Request{{TurnID: "turn-c", ResponseID: "resp-c"}}}, nil},
	}
	var got fs.Batch
	for i, c := range cases {
		step := fs.Step{Name: c.name, Attempt: c.attempt, LaunchID: c.launch, Handoff: upstream}
		batch, err := c.run(t.Context(), step, func(context.Context, []string) (fs.Result, error) { return c.result, c.err })
		if err != c.err {
			t.Fatal(err)
		}
		e := batch.Events[len(batch.Events)-1]
		if e.EventKey == "" || e.Observation.StartedAt.IsZero() || e.Observation.EndedAt.Before(e.Observation.StartedAt) {
			t.Fatalf("invalid event: %+v", e)
		}
		// The adapter keys observations before projection. Its fixture has no clock.
		e.EventKey = want.Events[i].EventKey
		e.Observation.StartedAt = time.Time{}
		e.Observation.EndedAt = time.Time{}
		got.Events = append(got.Events, e)
		got.Evidence = append(got.Evidence, batch.Evidence...)
	}
	actual, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	var a, b any
	if json.Unmarshal(actual, &a) != nil || json.Unmarshal(data, &b) != nil || !reflect.DeepEqual(a, b) {
		t.Fatalf("wire mismatch: %s", actual)
	}
}

func TestCallerOwnsExecution(t *testing.T) {
	t.Setenv("FACTORY_EXPORT_TOKEN", "parent-only")
	job := client(t, "personal workstation").Job("job-42")
	calls := 0
	ctx := t.Context()
	var launches []string
	for _, attempt := range []int{3, 1, 2} {
		batch, err := job.Claude(ctx, fs.Step{Name: "build", Visit: 2, Attempt: attempt}, func(received context.Context, env []string) (fs.Result, error) {
			calls++
			if received.Done() != ctx.Done() || len(env) != 5 || !slices.Contains(env, "SOUS_RUN_ID=job-42") ||
				!slices.Contains(env, "FANCYSAUCE_FACTORY_RUN_ENV=SOUS_RUN_ID") ||
				!slices.Contains(env, "FANCYSAUCE_FACTORY_LAUNCH_ENV=SOUS_LAUNCH_ID") ||
				!slices.Contains(env, "FANCYSAUCE_FACTORY_NAMESPACE=pool-1") {
				t.Fatalf("unexpected context or env: %v", env)
			}
			for _, line := range env {
				if id, ok := strings.CutPrefix(line, "SOUS_LAUNCH_ID="); ok {
					launches = append(launches, id)
				}
			}
			return fs.Result{SessionID: "session-a", Requests: []fs.Request{{RequestID: "req-a"}, {RequestID: "req-a"}, {TurnID: "t", ResponseID: "r"}, {RequestID: "req-b"}}}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		entry := batch.Evidence[0]
		if len(batch.Evidence) != 3 || entry.StepID != "build/2" || entry.Attempt != attempt || entry.LaunchID != launches[calls-1] || !strings.HasPrefix(entry.Host, "sc-host-sha256-") {
			t.Fatalf("bad evidence: %+v", batch)
		}
	}
	if calls != 3 || launches[0] == launches[1] || launches[1] == launches[2] {
		t.Fatalf("calls %d, launches %v", calls, launches)
	}
}

func TestOnlyExactProviderIDs(t *testing.T) {
	job := client(t, "pool-1").Job("job-42")
	for i, r := range []fs.Result{
		{SessionID: "thread-only"},
		{Requests: []fs.Request{{TurnID: "t", ResponseID: "r"}}},
		{SessionID: "thread", Requests: []fs.Request{{ResponseID: "r"}, {TurnID: "t"}, {TurnID: "t", ResponseID: "r", RequestID: "q"}, {TurnID: "t", ResponseID: "not an identifier"}}},
	} {
		b, err := job.Codex(t.Context(), fs.Step{Name: "review", Attempt: i + 1}, func(context.Context, []string) (fs.Result, error) { return r, context.Canceled })
		if err != context.Canceled || len(b.Evidence) != 1 || b.Events[1].Observation.Status != "cancelled" {
			t.Fatalf("unexpected claim %+v err %v", b, err)
		}
	}
}

func TestInvalidInputNeverStartsWorker(t *testing.T) {
	job := client(t, "pool-1").Job("job-42")
	worker := func(context.Context, []string) (fs.Result, error) {
		t.Fatal("unexpected call")
		return fs.Result{}, nil
	}
	for _, step := range []fs.Step{{Name: "bad name"}, {Name: "build", Attempt: -1}, {Name: "build", LaunchID: "bad value"}, {Name: "build", ParentStepID: "build/1"}, {Name: "build", Handoff: &fs.Handoff{IntegrationID: "scheduler", Host: "pool-1", ExecutionID: "job-42"}}} {
		if _, err := job.Claude(t.Context(), step, worker); err == nil {
			t.Fatalf("accepted %+v", step)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := job.Codex(ctx, fs.Step{Name: "review"}, worker); err != context.Canceled {
		t.Fatal(err)
	}
}

func TestCodexEventUUID(t *testing.T) {
	const uuid = "4ceb4b67-6715-5b3e-f497-cb440068e1b8"
	job := client(t, "worker").Job("job")
	attempt := 0
	run := func(event string) fs.Batch {
		attempt++
		t.Helper()
		b, err := job.Codex(t.Context(), fs.Step{Name: "review", Attempt: attempt}, func(context.Context, []string) (fs.Result, error) {
			req := fs.Request{TurnID: "turn", ResponseID: "response", EventUUID: event}
			return fs.Result{SessionID: "thread", Requests: []fs.Request{req, req}}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	with, without := run(uuid), run("")
	if len(with.Evidence) != 2 || len(without.Evidence) != 2 || with.Evidence[1].EventKey != without.Evidence[1].EventKey {
		t.Fatal("bridge must not change native identity or duplicate evidence")
	}
	data, err := json.Marshal(with)
	if err != nil || strings.Count(string(data), `"eventUuid":"`+uuid+`"`) != 1 {
		t.Fatal("missing eventUuid", err)
	}
	if len(run("invalid").Evidence) != 1 {
		t.Fatal("accepted malformed UUID")
	}
	b, err := job.Claude(t.Context(), fs.Step{Name: "build"}, func(context.Context, []string) (fs.Result, error) {
		return fs.Result{SessionID: "session", Requests: []fs.Request{{RequestID: "request", EventUUID: uuid}}}, nil
	})
	if err != nil || len(b.Evidence) != 1 {
		t.Fatal("accepted Codex evidence for Claude", err)
	}
}

func TestCollectorWarningCanFlushStep(t *testing.T) {
	stored := make(chan struct{}, 1)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stored <- struct{}{}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer receiver.Close()
	var sdk *fs.Client
	warned := false
	warn := func(string) {
		warned = true
		if err := sdk.ForceFlush(t.Context()); err != nil {
			t.Error(err)
		}
		select {
		case <-stored:
		default:
			t.Error("collector warning preceded step delivery after flush")
		}
	}
	sdk, err := fs.Init(fs.Config{APIKey: "fs_test", Name: "scheduler", Endpoint: receiver.URL, Warn: warn})
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Shutdown(t.Context())
	f, err := sdk.Factory(fs.Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.Job("job").Claude(t.Context(), fs.Step{Name: "build"}, func(context.Context, []string) (fs.Result, error) {
		return fs.Result{}, nil
	})
	if err != nil || !warned {
		t.Fatal("expected collector warning", err)
	}
}
