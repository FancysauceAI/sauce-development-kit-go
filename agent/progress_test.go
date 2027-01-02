package agent

import (
	"context"
	"encoding/json"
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
			script := claudeStart + claudeInit + strings.Replace(claudeDone, `{"type":"result"`, "hold\n"+`{"type":"result"`, 1)
			if cli == "codex" {
				run = (Codex{}).Run
				script = agreeingCodex(t) + "hold\n" + codexDone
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
				got.Evidence = append(got.Evidence, b.Evidence...)
				for _, e := range b.Evidence {
					if cli == "codex" && e.Kind == "request" && (len(got.Events) != 3 || e.EventUUID == "") {
						t.Error("premature or uncorrelated Codex request", e)
					}
					if e.RequestID == "req" || cli == "codex" && e.Kind == "launch" {
						if len(got.Events) != 2 || got.Events[0].Observation.Status != "running" || len(got.Events[1].Observation.Links) != 1 {
							t.Error("missing live start or session")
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
			f, err := c.Factory(fs.Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool", InstallID: "install"})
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
			if cli == "codex" {
				// Keep the fake CLI open past two automatic delivery windows.
				<-time.After(2200 * time.Millisecond)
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
			if cli == "codex" && (len(got.Evidence) != 3 || got.Evidence[1].ResponseID != "a" || got.Evidence[2].ResponseID != "b" || got.Evidence[1].EventUUID == got.Evidence[2].EventUUID) {
				t.Fatal("expected two distinct final UUIDs", got)
			}
			if !reflect.DeepEqual(out.Batch, got) {
				t.Fatal("returned records differ from those delivered", out.Batch, got)
			}
		})
	}
}

func agreeingCodex(t *testing.T) string {
	s, _, _ := strings.Cut(codexDialogue(t, "trusted"), `{"method":"rawResponse/completed"`)
	const total = `{"inputTokens":48346,"cachedInputTokens":44032,"outputTokens":392,"totalTokens":48738}`
	for _, v := range []struct{ id, last, sum string }{{"a", usageA, usageA}, {"b", usageB, total}} {
		s += `{"method":"rawResponse/completed","params":{"threadId":"thread","turnId":"turn","responseId":"` + v.id + `","usage":` + v.last + `}}
{"method":"thread/tokenUsage/updated","params":{"threadId":"thread","turnId":"turn","tokenUsage":{"last":` + v.last + `,"total":` + v.sum + `}}}
`
	}
	return s
}

func TestCodexInterruptedRequests(t *testing.T) {
	terminal(t)
	put(t, "dialogue", agreeingCodex(t))
	out, err := (Codex{}).Run(t.Context(), testJob(t, "install", nil), step, "hello")
	if err == nil || len(out.Batch.Evidence) != 3 || out.Batch.Evidence[1].EventUUID != "" || out.Batch.Evidence[2].EventUUID != "" {
		t.Fatal("expected both native IDs on early exit", err, out.Batch)
	}
}
