package agent

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func goBundle(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	name := "fancysauce"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	for _, path := range []string{goLauncher, filepath.Join("bin", runtime.GOOS+"-"+runtime.GOARCH, name)} {
		file := filepath.Join(dir, path)
		if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte("fixture"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestClaudeGoCollector(t *testing.T) {
	root := goBundle(t)
	path := filepath.Join(root, ".claude-plugin", "plugin.json")
	if err := os.Mkdir(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	hook := `[{"matcher":"","hooks":[{"type":"command","command":"bash \"${CLAUDE_PLUGIN_ROOT}/bin/fancysauce\" collect --agent claude-code"},{"type":"command","command":"extra"}]}]`
	manifest := `{"name":"fancysauce-savings-staging","hooks":{"SessionStart":` + hook + `,"UserPromptSubmit":` + hook + `,"Stop":` + hook + `}}`
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(manifest)
	staged, err := stage(root, true)
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(staged.Path)
	data, err := os.ReadFile(filepath.Join(staged.Path, ".claude-plugin", "plugin.json"))
	if err != nil || strings.Contains(string(data), "extra") || strings.Count(string(data), "collect --agent claude-code") != 3 {
		t.Fatal("unexpected collector manifest", err)
	}
	if _, err := os.Stat(filepath.Join(staged.Path, goLauncher)); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		strings.Replace(manifest, "Stop", "Other", 1),
		strings.Replace(manifest, "--agent claude-code", "--agent claude-code; extra", 1),
		strings.Replace(manifest, "-staging", "-other", 1),
	} {
		write(bad)
		if _, err := stage(root, true); err == nil {
			t.Fatal("accepted unexpected command or plugin")
		}
	}
	write(manifest)
	if err := os.RemoveAll(filepath.Join(root, "bin", runtime.GOOS+"-"+runtime.GOARCH)); err != nil {
		t.Fatal(err)
	}
	if _, err := stage(root, true); err == nil {
		t.Fatal("accepted incomplete bundle")
	}
}

func TestCodexGoPlugin(t *testing.T) {
	root := goBundle(t)
	root, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	c := codexCollector{plugin: "fancysauce-savings-staging@test"}
	h := hook{Source: "plugin", PluginID: c.plugin, SourcePath: filepath.Join(root, "hooks.json"), Enabled: true, HandlerType: "command", TrustStatus: "trusted", Command: `bash "${CLAUDE_PLUGIN_ROOT}/bin/fancysauce" collect --agent codex`}
	for _, command := range []string{h.Command, strings.Replace(h.Command, "${CLAUDE_PLUGIN_ROOT}", root, 1)} {
		h.Command = command
		session, prompt := h, h
		session.EventName = "sessionStart"
		prompt.EventName = "userPromptSubmit"
		var list codexReply
		if err := json.Unmarshal([]byte(`{"data":[{}]}`), &list); err != nil {
			t.Fatal(err)
		}
		list.Data[0].Hooks = []hook{session, prompt}
		if _, err := list.required(c); err != nil {
			t.Fatal(err)
		}
		list.Data[0].Hooks[0].Command += " --extra"
		if _, err := list.required(c); err == nil {
			t.Fatal("accepted modified collector")
		}
	}
}

func TestCodexManaged(t *testing.T) {
	const path = "/etc/codex/hooks/fancysauce-nightly.sh"
	c := codexCollector{managed: path, job: testJob(t, "install", nil), home: t.TempDir()}
	markSession(t, c.home, "fancysauce-savings-nightly-test", "01a0f8c5-f490-7ab0-89e3-a1392861f0f5")
	if !c.valid() || (codexCollector{managed: path, plugin: "fancysauce-savings@test"}).valid() || (codexCollector{managed: "relative"}).valid() {
		t.Fatal("ambiguous collector")
	}
	list := `{"data":[{"hooks":[
		{"source":"system","isManaged":true,"trustStatus":"managed","sourcePath":"/etc/codex/hooks","eventName":"sessionStart","handlerType":"command","enabled":true,"command":"/etc/codex/hooks/fancysauce-nightly.sh SessionStart","currentHash":"first"},
		{"source":"system","isManaged":true,"trustStatus":"managed","sourcePath":"/etc/codex/hooks","eventName":"userPromptSubmit","handlerType":"command","enabled":true,"command":"/etc/codex/hooks/fancysauce-nightly.sh UserPromptSubmit"},
		{"source":"system","isManaged":true,"trustStatus":"managed","sourcePath":"/etc/codex/hooks","eventName":"stop","handlerType":"command","enabled":true,"command":"/etc/codex/hooks/fancysauce-nightly.sh Stop"}
	]}]}`
	list = strings.NewReplacer("\n", "", "\t", "").Replace(list)
	c.requireStop = true
	for _, tc := range []struct {
		name, old, new string
		after          bool
	}{
		{"managed", "", "", false},
		{"modified", "managed", "modified", false},
		{"wrong source", "system", "project", false},
		{"unmanaged", `"isManaged":true`, `"isManaged":false`, false},
		{"alternate launcher", "nightly.sh", "other.sh", false},
		{"changed path", "/etc/codex/hooks", "/etc/other", false},
		{"async", `"enabled":true`, `"enabled":true,"async":true`, false},
		{"changed hash", "first", "second", false},
		{"missing Stop", "stop", "other", false},
		{"missing completion", "stop", "other", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			threadList := list
			complete := "stop"
			if tc.after {
				complete = tc.new
			} else if tc.old != "" {
				threadList = strings.ReplaceAll(list, tc.old, tc.new)
			}
			s, writes := script(
				`{"id":1,"result":{}}`, `{"id":2,"result":`+list+`}`,
				`{"id":3,"result":{"thread":{"id":"01a0f8c5-f490-7ab0-89e3-a1392861f0f5"},"modelProvider":"factory"}}`,
				`{"id":4,"result":`+threadList+`}`, `{"id":5,"result":{"turn":{"id":"turn"}}}`,
				`{"method":"hook/completed","params":{"threadId":"01a0f8c5-f490-7ab0-89e3-a1392861f0f5","turnId":"turn","run":{"source":"system","sourcePath":"/etc/codex/hooks","eventName":"sessionStart","status":"completed"}}}`,
				`{"method":"hook/completed","params":{"threadId":"01a0f8c5-f490-7ab0-89e3-a1392861f0f5","turnId":"turn","run":{"source":"system","sourcePath":"/etc/codex/hooks","eventName":"userPromptSubmit","status":"completed"}}}`,
				`{"method":"rawResponse/completed","params":{"threadId":"01a0f8c5-f490-7ab0-89e3-a1392861f0f5","turnId":"turn","responseId":"resp_a","usage":`+usageA+`}}`,
				`{"method":"thread/tokenUsage/updated","params":{"threadId":"01a0f8c5-f490-7ab0-89e3-a1392861f0f5","turnId":"turn","tokenUsage":{"total":`+usageA+`,"last":`+usageA+`}}}`,
				`{"method":"hook/completed","params":{"threadId":"01a0f8c5-f490-7ab0-89e3-a1392861f0f5","turnId":"turn","run":{"source":"system","sourcePath":"/etc/codex/hooks","eventName":"`+complete+`","status":"completed"}}}`,
				`{"method":"turn/completed","params":{"threadId":"01a0f8c5-f490-7ab0-89e3-a1392861f0f5","turn":{"id":"turn","status":"completed"}}}`)
			var ids fs.Result
			err := (&server{stream: s}).turn(Worker{Dir: t.TempDir(), RequireCollector: true}, c, "private", true, &Result{}, &ids)
			if !strings.Contains(writes.String(), `"ephemeral":false`) {
				t.Fatal("missing persistent thread request")
			}
			if tc.old != "" {
				if err == nil || len(ids.Requests) > 0 || strings.Contains(writes.String(), `"private"`) != tc.after {
					t.Fatal("expected refusal", err)
				}
			} else if err != nil || len(ids.Requests) != 1 || ids.Requests[0].EventUUID != "4ceb4b67-6715-5b3e-f497-cb440068e1b8" {
				t.Fatal(err, ids)
			}
		})
	}
}

const usageA = `{"inputTokens":23000,"cachedInputTokens":22000,"outputTokens":200,"totalTokens":23200}`
const usageB = `{"inputTokens":25346,"cachedInputTokens":22032,"outputTokens":192,"totalTokens":25538}`

func TestCodexResponseIdentities(t *testing.T) {
	const thread = "01a0f8c5-f490-7ab0-89e3-a1392861f0f5"
	const sum = `{"inputTokens":48346,"cachedInputTokens":44032,"outputTokens":392,"totalTokens":48738}`
	for _, tc := range []string{"both", "missing", "duplicate", "bad total", "bad cumulative cache", "missing cache", "malformed", "null", "mismatched", "failed"} {
		t.Run(tc, func(t *testing.T) {
			var r codexResponses
			r.add("turn", "resp_a", []byte(usageA))
			r.checkpoint([]byte(`{"last":` + usageA + `,"total":` + usageA + `}`))
			b, total, id := usageB, sum, "resp_b"
			switch tc {
			case "malformed":
				b = `{"inputTokens":"23000"}`
			case "null":
				b = "null"
			case "duplicate":
				id = "resp_a"
			case "missing cache":
				b = strings.Replace(b, "cachedInputTokens", "other", 1)
			case "bad cumulative cache":
				total = strings.Replace(sum, "44032", "44031", 1)
			case "bad total":
				total = usageA
			case "mismatched":
				b = strings.Replace(b, "22032", "1", 1)
			}
			if tc != "missing" {
				r.checkpoint([]byte(`{"last":` + usageB + `,"total":` + total + `}`))
			}
			r.add("turn", id, []byte(b))
			ids := r.requests(thread, tc != "failed")
			if len(ids) != 2 || ids[0].ResponseID != "resp_a" || ids[1].ResponseID != id {
				t.Fatal("lost native IDs")
			}
			if tc == "both" {
				if ids[0].EventUUID != "4ceb4b67-6715-5b3e-f497-cb440068e1b8" || ids[1].EventUUID != "28b81304-e1c0-02a7-2a7b-51def78817f5" {
					t.Fatal(ids)
				}
			} else if ids[0].EventUUID != "" || ids[1].EventUUID != "" {
				t.Fatal("unverified event IDs")
			}
		})
	}
}
