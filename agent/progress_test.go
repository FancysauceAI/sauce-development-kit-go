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
				script = strings.Replace(codexDialogue(t, "trusted"), codexDone, "hold\n"+codexDone, 1)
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
					if e.RequestID == "req" || e.ResponseID == "response" {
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
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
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
			if !reflect.DeepEqual(out.Batch, got) {
				t.Fatal("returned records differ from those delivered", out.Batch, got)
			}
		})
	}
}
