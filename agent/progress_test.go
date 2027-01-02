package agent

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestLiveAgentProgress(t *testing.T) {
	for _, cli := range []string{"claude", "codex"} {
		t.Run(cli, func(t *testing.T) {
			terminal(t)
			run := (Claude{}).Run
			session := "session"
			script := strings.Replace(claudePlain, claudeDone, "hold\n"+claudeDone, 1)
			if cli == "codex" {
				run = (Codex{}).Run
				session = "thread"
				script = strings.Replace(codexPlain, codexTurn, "hold\n"+codexTurn, 1)
			}
			put(t, "dialogue", script)
			progress := make(chan struct{}, 1)
			var got fs.Batch
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var b fs.Batch
				if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
					t.Error(err)
				}
				got.Events = append(got.Events, b.Events...)
				for _, e := range b.Events {
					if e.Observation.Status == "running" && e.Observation.SessionID == session {
						if len(got.Events) != 2 || got.Events[0].Observation.SessionID != "" || got.Events[0].Observation.Status != "running" || got.Events[0].EventKey == e.EventKey {
							t.Error("missing distinct live start and session")
						}
						progress <- struct{}{}
					}
				}
				w.WriteHeader(204)
			}))
			defer srv.Close()
			c, err := fs.Init(fs.Config{APIKey: "fs_test", Name: "scheduler", Endpoint: srv.URL})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Shutdown(t.Context())
			f, err := c.Factory(fs.Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool"})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			done := make(chan struct{})
			var out Result
			go func() {
				defer close(done)
				out, err = run(ctx, f.Job("job"), step, "hello")
			}()
			select {
			case <-progress:
			case <-done:
				t.Fatal("agent ended before reporting", err)
			case <-ctx.Done():
				t.Fatal("no live progress")
			}
			if err := os.WriteFile("release", nil, 0600); err != nil {
				t.Fatal(err)
			}
			<-done
			if err != nil || out.Text != "done" {
				t.Fatal("lost agent result", err)
			}
			if err := c.ForceFlush(ctx); err != nil {
				t.Fatal(err)
			}
			if len(got.Events) != 3 || got.Events[2].Observation.SessionID != session || got.Events[2].Observation.Status != "completed" {
				t.Fatal("missing session on final event", got)
			}
			if !reflect.DeepEqual(out.Batch, got) {
				t.Fatal("returned records differ from those delivered", out.Batch, got)
			}
		})
	}
}

func TestCodexInterruptedSession(t *testing.T) {
	for _, tc := range []string{"exit", "timeout", "cancel"} {
		t.Run(tc, func(t *testing.T) {
			terminal(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			script := strings.TrimSuffix(codexPlain, codexDone)
			var w Worker
			if tc == "timeout" {
				w.Timeout = time.Second
				script += "wait\n"
			}
			if tc == "cancel" {
				// Wait for the SDK to start the turn before interrupting it.
				script += `{"id":"seen","method":"item/fileChange/requestApproval","params":{}}
read
wait
`
				go func() {
					for {
						select {
						case <-ctx.Done():
							return
						case <-time.After(5 * time.Millisecond):
							data, _ := os.ReadFile("invocation")
							if strings.Contains(string(data), `"id":"seen"`) {
								cancel()
								return
							}
						}
					}
				}()
				w.Timeout = 5 * time.Second
			}
			put(t, "dialogue", script)
			out, err := (Codex{Worker: w}).Run(ctx, testJob(t, nil), step, "hello")
			if err == nil || tc == "timeout" && !errors.Is(err, context.DeadlineExceeded) || tc == "cancel" && !errors.Is(err, context.Canceled) || len(out.Batch.Events) != 3 || out.Batch.Events[2].Observation.SessionID != "thread" {
				t.Fatal("expected interrupted turn with session", err, out.Batch)
			}
		})
	}
}
