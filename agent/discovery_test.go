package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func verifyClaim(t *testing.T, out Result, err error, id string) {
	t.Helper()
	if err != nil || out.Text != "done" || len(out.Batch.Events) < 2 || len(out.Batch.Evidence) != 2 {
		t.Fatal("expected a completed turn with launch and request", out, err)
	}
	links := out.Batch.Events[len(out.Batch.Events)-1].Observation.Links
	if len(links) != 1 || links[0].ID != out.SessionID || links[0].InstallID != id || out.Batch.Evidence[0].InstallID != id || out.Batch.Evidence[1].InstallID != id {
		t.Fatal("incorrect installation or session", out.Batch)
	}
}

const installedClaude = `[{"name":"fancysauce-savings","source":"fancysauce-savings@test.market","path":"plugin"}]`
const claudeInit = `read
collect
{"type":"system","subtype":"hook_response","outcome":"error"}
{"type":"system","subtype":"init","session_id":"session","plugins":` + installedClaude + `}
`

func TestClaudeCollectorDiscovery(t *testing.T) {
	terminal(t)
	dir, _, _ := claudeFixture(t)
	config := os.Getenv("CLAUDE_CONFIG_DIR")
	put(t, filepath.Join(config, "plugins", "data", "fancysauce-savings-test-market", "install.json"), `{"install_id":"discovered"}`)
	put(t, "installed", `[{"id":"fancysauce-savings@test.market","enabled":true}]`)
	put(t, "dialogue", claudeStart+`read
{"type":"control_response","response":{"request_id":"collector","subtype":"success","response":{"plugins":`+installedClaude+`}}}
`+claudeInit+claudeDone)
	a := Claude{Worker: Worker{RequireCollector: true}, PluginDirs: []string{dir, dir}}
	out, err := a.Run(t.Context(), testJob(t, "", nil), step, "hello")
	verifyClaim(t, out, err, "discovered")
	inv, frames := recorded(t, ".")
	if strings.Contains(frames, `"plugins":`) || strings.Contains(strings.Join(inv.Args, " "), "--plugin-dir") {
		t.Fatal("mounted a second collector")
	}
	put(t, "dialogue", claudeStart+claudeInit+claudeDone)
	out, err = (Claude{}).Run(t.Context(), testJob(t, "override", nil), step, "hello")
	verifyClaim(t, out, err, "override")
}

func TestClaudeInlineAndFirstInstall(t *testing.T) {
	terminal(t)
	dir, _, _ := claudeFixture(t)
	config := t.TempDir()
	file := filepath.Join(config, "plugins", "data", "fancysauce-savings-inline", "install.json")
	if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
		t.Fatal(err)
	}
	put(t, "install-path", file)
	put(t, "installed", "[]")
	init := strings.NewReplacer("collect\n", "inline\n", "@test.market", "@inline", `"path":"plugin"`, `"path":"$STAGED"`).Replace(claudeInit)
	put(t, "dialogue", strings.Replace(claudeStart, `"response":{}`, `"response":{"plugins_applied":true}`, 1)+init+"install\n"+claudeDone)
	a := Claude{Worker: Worker{Ephemeral: true, MCPServers: map[string]map[string]any{}}, ConfigDir: config, PluginDirs: []string{dir, dir}, Tools: []string{}, SettingSources: []string{}, MaxTurns: 1}
	out, err := a.Run(t.Context(), testJob(t, "", nil), step, "hello")
	verifyClaim(t, out, err, "new-install")
	inv, frames := recorded(t, ".")
	if strings.Count(frames, `"type":"local"`) != 1 || !strings.Contains(strings.Join(inv.Args, "|"), `--max-turns|1|--setting-sources||--tools||--strict-mcp-config|--no-session-persistence`) {
		t.Fatal("expected one isolated collector", inv.Args, frames)
	}
}

func TestClaudeStrictWithholdsPrompt(t *testing.T) {
	terminal(t)
	const reply = `read
{"type":"control_response","response":{"request_id":"collector","subtype":"success","response":{"plugins":%s}}}
read
`
	for _, plugins := range []string{"[]", `[{"name":"other","path":"other"}]`} {
		put(t, "dialogue", claudeStart+fmt.Sprintf(reply, plugins))
		a := Claude{Worker: Worker{RequireCollector: true}}
		out, err := a.Run(t.Context(), testJob(t, "", nil), step, "withhold")
		_, frames := recorded(t, ".")
		if err == nil || len(out.Batch.Evidence) != 0 || strings.Contains(frames, "withhold") {
			t.Fatal(err, frames)
		}
	}
}

func codexDialogue(t *testing.T, trust string) string {
	t.Helper()
	root := t.TempDir()
	var hooks []hook
	for _, event := range []string{"sessionStart", "userPromptSubmit", "stop"} {
		hooks = append(hooks, hook{Source: "plugin", SourcePath: filepath.Join(root, "hooks.json"), PluginID: "fancysauce-savings@test", EventName: event, HandlerType: "command", Enabled: true, TrustStatus: trust, Status: "completed", Command: `node "` + filepath.Join(root, "dist/agents/codex/collect.mjs") + `"`})
	}
	data, _ := json.Marshal(hooks)
	list := `"result":{"data":[{"hooks":` + string(data) + `,"errors":[{"path":"other"}]}]}}` + "\n"
	s := codexStart + `{"id":2,` + list + codexThread + `{"id":4,` + list + codexTurn
	s += `collect
{"method":"hook/completed","params":{"threadId":"thread","turnId":"turn","run":{"source":"plugin","sourcePath":"other","eventName":"stop","status":"failed"}}}
`
	for _, h := range hooks {
		raw, _ := json.Marshal(h)
		s += `{"method":"hook/completed","params":{"threadId":"thread","turnId":"turn","run":` + string(raw) + "}}\n"
	}
	return s + `{"method":"rawResponse/completed","params":{"threadId":"thread","turnId":"turn","responseId":"response"}}
` + codexDone
}

func TestCodexCollectorDiscovery(t *testing.T) {
	terminal(t)
	file := filepath.Join(os.Getenv("CODEX_HOME"), "plugins", "data", "fancysauce-savings-test", "install.json")
	put(t, file, `{"install_id":"discovered"}`)
	put(t, filepath.Join(os.Getenv("CODEX_HOME"), "plugins/data/fancysauce-savings/install.json"), `{"install_id":"stale"}`)
	put(t, "dialogue", codexDialogue(t, "trusted"))
	for _, override := range []string{"", "override"} {
		want := override
		if want == "" {
			want = "discovered"
		}
		out, err := (Codex{Worker: Worker{RequireCollector: true}}).Run(t.Context(), testJob(t, override, nil), step, "hello")
		verifyClaim(t, out, err, want)
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	put(t, "install-path", file)
	put(t, "dialogue", strings.Replace(codexDialogue(t, "trusted"), codexDone, "install\n"+codexDone, 1))
	out, err := (Codex{}).Run(t.Context(), testJob(t, "", nil), step, "hello")
	verifyClaim(t, out, err, "new-install")
}

func TestCodexUntrustedAndMissing(t *testing.T) {
	terminal(t)
	for _, script := range []string{codexPlain, codexDialogue(t, "untrusted")} {
		warnings := 0
		job := testJob(t, "override", func(string) { warnings++ })
		put(t, "dialogue", script)
		for i, strict := range []bool{false, true} {
			out, err := (Codex{Worker: Worker{RequireCollector: strict}}).Run(t.Context(), job, attempt(i+1), "private")
			_, frames := recorded(t, ".")
			if (err != nil) != strict || strings.Contains(frames, `"text":"private"`) == strict || len(out.Batch.Evidence) > 0 || len(out.Batch.Events[0].Observation.Links) != 0 || strings.Contains(frames, `"experimentalRawEvents":true`) {
				t.Fatal(err, frames, out)
			}
			if !strict && out.Text != "done" {
				t.Fatal("lost provider result")
			}
		}
		if warnings != 1 {
			t.Fatal("expected one warning", warnings)
		}
	}
}

func TestConcurrentAgents(t *testing.T) {
	terminal(t)
	job := testJob(t, "", nil)
	put(t, filepath.Join(os.Getenv("CLAUDE_CONFIG_DIR"), "plugins/data/fancysauce-savings-test-market/install.json"), `{"install_id":"one"}`)
	put(t, filepath.Join(os.Getenv("CODEX_HOME"), "plugins/data/fancysauce-savings-test/install.json"), `{"install_id":"two"}`)
	var wg sync.WaitGroup
	for i := range 4 {
		dir := t.TempDir()
		w := Worker{Dir: dir}
		run, script, want := Claude{Worker: w}.Run, claudeStart+claudeInit+claudeDone, "one"
		if i%2 == 1 {
			run, script, want = Codex{Worker: w}.Run, codexDialogue(t, "trusted"), "two"
		}
		put(t, filepath.Join(dir, "dialogue"), script)
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, err := run(t.Context(), job, fs.Step{Name: "work", Attempt: i + 1}, "hello")
			if err != nil || len(out.Batch.Evidence) != 2 || out.Batch.Evidence[0].InstallID != want {
				t.Errorf("mixed up concurrent workers: %v %v", err, out.Batch)
			}
		}()
	}
	wg.Wait()
}

func TestTerminalExitAndTimeout(t *testing.T) {
	terminal(t)
	job := testJob(t, "", nil)
	put(t, "dialogue", "read\n")
	if _, err := (Claude{}).Run(t.Context(), job, step, "hello"); err == nil {
		t.Fatal("accepted early exit")
	}
	put(t, "dialogue", "wait\n")
	if _, err := (Codex{Worker: Worker{Timeout: 50 * time.Millisecond}}).Run(t.Context(), job, attempt(2), "hello"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestClaudeCollectorChanged(t *testing.T) {
	terminal(t)
	job := testJob(t, "override", nil)
	const preflight = `read
{"type":"control_response","response":{"request_id":"collector","subtype":"success","response":{"plugins":` + installedClaude + `}}}
`
	put(t, "dialogue", claudeStart+preflight+strings.Replace(claudeInit, `"path":"plugin"`, `"path":"other"`, 1)+claudeDone)
	out, err := (Claude{Worker: Worker{RequireCollector: true}}).Run(t.Context(), job, step, "hello")
	if err == nil || len(out.Batch.Evidence) != 0 {
		t.Fatal("claimed a different plugin", out, err)
	}
}

func TestDefaultConfigFolders(t *testing.T) {
	terminal(t)
	t.Setenv("CLAUDE_CONFIG_DIR", "")
	t.Setenv("CODEX_HOME", "")
	home := os.Getenv("HOME")
	put(t, filepath.Join(home, ".claude/plugins/data/fancysauce-savings-test-market/install.json"), `{"install_id":"one"}`)
	put(t, filepath.Join(home, ".codex/plugins/data/fancysauce-savings-test/install.json"), `{"install_id":"two"}`)
	job := testJob(t, "", nil)
	init := strings.Replace(claudeInit, `"source":"fancysauce-savings@test.market","path":"plugin"`, `"path":"plugins/cache/test.market/fancysauce-savings/1"`, 1)
	put(t, "dialogue", claudeStart+init+claudeDone)
	out, err := (Claude{}).Run(t.Context(), job, step, "hello")
	verifyClaim(t, out, err, "one")
	put(t, "dialogue", codexDialogue(t, "trusted"))
	out, err = (Codex{}).Run(t.Context(), job, attempt(2), "hello")
	verifyClaim(t, out, err, "two")
}

func TestBrokenCollector(t *testing.T) {
	terminal(t)
	job := testJob(t, "", nil)
	put(t, filepath.Join(os.Getenv("CLAUDE_CONFIG_DIR"), "plugins/data/fancysauce-savings-test-market/install.json"), `{"install_id":`)
	put(t, "dialogue", claudeStart+claudeInit+claudeDone)
	out, err := (Claude{}).Run(t.Context(), job, step, "hello")
	if err != nil || out.Text != "done" || len(out.Batch.Evidence) != 0 {
		t.Fatal("invalid install file", out, err)
	}
	put(t, "dialogue", strings.Replace(codexPlain, `"result":{"data":[{"hooks":[]}]}`, `"error":{"code":-32601}`, 1))
	out, err = (Codex{}).Run(t.Context(), job, attempt(2), "hello")
	if err != nil || out.Text != "done" || len(out.Batch.Evidence) != 0 {
		t.Fatal("hook lookup failure", out, err)
	}
}

func TestDefaultTimeout(t *testing.T) {
	w, err := (Worker{}).validate()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := w.runContext(context.Background())
	defer cancel()
	if _, ok := ctx.Deadline(); ok {
		t.Fatal("unexpected default deadline")
	}
	parent, stop := context.WithTimeout(t.Context(), time.Hour)
	defer stop()
	ctx, cancel = w.runContext(parent)
	defer cancel()
	if got, _ := ctx.Deadline(); time.Until(got) < 59*time.Minute {
		t.Fatal("worker shortened caller deadline")
	}
}

func TestCodexSessionFlagsCollector(t *testing.T) {
	const command = `bash "${CLAUDE_PLUGIN_ROOT}/bin/fancysauce" collect --agent codex`
	const guard = `[ -x "${CLAUDE_PLUGIN_ROOT}/bin/fancysauce" ] || exit 0; exec `
	for _, mode := range []string{"alone", "unguarded", "managed", "plugin", "modified", "modified stop", "other command", "no session", "wrong order"} {
		t.Run(mode, func(t *testing.T) {
			home := t.TempDir()
			if mode != "no session" {
				markSession(t, home, "fancysauce-savings-test", "thread")
			}
			cmd := guard + command
			if mode == "unguarded" {
				cmd = command
			}
			if mode == "other command" {
				cmd += " --extra"
			}
			trust := "trusted"
			if mode == "modified" {
				trust = "modified"
			}
			var hooks []string
			var completed string
			for i, event := range []string{"sessionStart", "userPromptSubmit", "stop"} {
				if mode == "modified stop" && event == "stop" {
					trust = "modified"
				}
				if mode == "managed" {
					hooks = append(hooks, fmt.Sprintf(`{"eventName":%q,"source":"system","sourcePath":"/etc/codex/hooks","isManaged":true,"trustStatus":"managed","enabled":true,"handlerType":"command","command":"/etc/codex/hooks/fancysauce.sh %s"}`, event, strings.ToUpper(event[:1])+event[1:]))
				}
				if mode == "plugin" {
					hooks = append(hooks, fmt.Sprintf(`{"eventName":%q,"source":"plugin","sourcePath":"/plugin/hooks.json","pluginId":"fancysauce-savings@test","trustStatus":"trusted","enabled":true,"handlerType":"command","command":%q}`, event, command))
				}
				matcher := "null"
				if i == 0 {
					matcher = `""`
				}
				h := fmt.Sprintf(`{"eventName":%q,"source":"sessionFlags","sourcePath":"/<session-flags>/config.toml","pluginId":null,"isManaged":false,"trustStatus":%q,"enabled":true,"async":false,"handlerType":"command","matcher":%s,"command":%q,"displayOrder":%d}`, event, trust, matcher, cmd, i+1)
				hooks = append(hooks, h)
				order := i + 1
				if mode == "wrong order" {
					order++
				}
				completed += fmt.Sprintf(`{"method":"hook/completed","params":{"threadId":"thread","turnId":"turn","run":{"eventName":%q,"source":"sessionFlags","sourcePath":"/<session-flags>/config.toml","status":"completed","executionMode":"sync","displayOrder":%d}}}
`, event, order)
			}
			hooks = append(hooks, fmt.Sprintf(`{"eventName":"sessionStart","source":"user","trustStatus":"modified","enabled":true,"handlerType":"command","command":%q}`, cmd))
			frames := strings.ReplaceAll(codexPlain, `"hooks":[]`, `"hooks":[`+strings.Join(hooks, ",")+`]`)
			frames = strings.Replace(frames, codexDone, completed+`{"method":"rawResponse/completed","params":{"threadId":"thread","turnId":"turn","responseId":"response"}}
`+codexDone, 1)
			a := Codex{CodexHome: home, Worker: Worker{RequireCollector: true, Start: func(context.Context, Command) (Process, error) {
				return frameProcess(strings.ReplaceAll(frames, "read\n", "")), nil
			}}}
			out, err := a.Run(t.Context(), testJob(t, "", nil), step, "hello")
			switch mode {
			case "modified", "modified stop", "other command", "no session", "wrong order":
				if err == nil || len(out.Batch.Evidence) != 0 {
					t.Fatal("accepted unverified session hooks")
				}
			default:
				verifyClaim(t, out, err, "install")
				if out.InstallID != "install" {
					t.Fatal("missing collector installation")
				}
			}
		})
	}
}
