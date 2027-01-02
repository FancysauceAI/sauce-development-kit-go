package agent

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestOneOffCollector(t *testing.T) {
	terminal(t)
	dir, _, _ := claudeFixture(t)
	put(t, "installed", "[]")
	put(t, filepath.Join(os.Getenv("CLAUDE_CONFIG_DIR"), "plugins/data/fancysauce-savings-inline/install.json"), `{"install_id":"install"}`)
	init := strings.NewReplacer("collect\n", "inline\n", `"path":"plugin"`, `"path":"$STAGED"`).Replace(claudeInit)
	preflight := `read
{"type":"control_response","response":{"request_id":"collector","subtype":"success","response":{"plugins":[{"name":"fancysauce-savings","source":"fancysauce-savings@test.market","path":"$STAGED"}]}}}
`
	put(t, "dialogue", strings.Replace(claudeStart, `"response":{}`, `"response":{"plugins_applied":true}`, 1)+preflight+init+claudeDone)
	starts := 0
	w := Worker{RequireCollector: true, Ephemeral: true, Start: func(ctx context.Context, c Command) (Process, error) {
		starts++
		for _, kv := range c.Env {
			if strings.HasPrefix(kv, "FANCYSAUCE_FACTORY_") || strings.HasPrefix(kv, "SOUS_") {
				t.Fatal("factory environment on one-off")
			}
		}
		return startLocal(ctx, c)
	}}
	out, err := (Claude{Worker: w, PluginDirs: []string{dir}}).Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
	if err != nil || starts != 2 || out.InstallID != "install" || out.SessionID != "session" || !slices.Equal(out.Requests, []fs.Request{{RequestID: "req"}}) || len(out.Batch.Events)+len(out.Batch.Evidence) != 0 {
		t.Fatal("one-off Claude", err)
	}
	w.Ephemeral = false
	put(t, filepath.Join(os.Getenv("CODEX_HOME"), "plugins/data/fancysauce-savings-test/install.json"), `{"install_id":"install"}`)
	put(t, "dialogue", agreeingCodex(t)+codexDone)
	out, err = (Codex{Worker: w}).Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
	if err != nil || out.InstallID != "install" || out.SessionID != "thread" || len(out.Requests) != 2 || out.Requests[1].EventUUID != "8f3370f4-7f1a-ac1f-9ad1-e00463c50a7e" || len(out.Batch.Events)+len(out.Batch.Evidence) != 0 {
		t.Fatal("one-off Codex", err)
	}
	put(t, "dialogue", codexPlain)
	if _, err = (Codex{Worker: w}).Run(t.Context(), fs.Job{}, fs.Step{}, "withhold"); err == nil {
		t.Fatal("missing collector accepted")
	}
}
