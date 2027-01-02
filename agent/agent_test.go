package agent

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

type recorder struct{ bytes.Buffer }

func (*recorder) Close() error { return nil }

func script(lines ...string) (stream, *recorder) {
	input := &recorder{}
	return stream{context.Background(), input, bufio.NewScanner(strings.NewReader(strings.Join(lines, "\n")))}, input
}

func claudeFixture(t *testing.T) (dir, manifest, body string) {
	t.Helper()
	dir = t.TempDir()
	manifest = filepath.Join(dir, ".claude-plugin", "plugin.json")
	script := filepath.Join(dir, collector)
	for _, file := range []string{script, manifest} {
		if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(script, nil, 0600); err != nil {
		t.Fatal(err)
	}
	group := `[{"hooks":[{"type":"command","command":"node","args":["` + collectorArg + `"]},{"type":"command","command":"extra"}]}]`
	body = `{"name":"fancysauce-savings","skills":"extra","hooks":{"SessionStart":` + group + `,"UserPromptSubmit":` + group + `}}`
	if err := os.WriteFile(manifest, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return dir, manifest, body
}

func TestClaudeCollectorOnly(t *testing.T) {
	dir, manifest, body := claudeFixture(t)
	plugin, err := stage(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(plugin.Path)
	data, err := os.ReadFile(filepath.Join(plugin.Path, ".claude-plugin", "plugin.json"))
	if err != nil || bytes.Contains(data, []byte("extra")) || bytes.Count(data, []byte(collectorArg)) != 2 {
		t.Fatalf("unexpected staged manifest %s (%v)", data, err)
	}
	if err := os.WriteFile(manifest, []byte(strings.Replace(body, collectorArg, "other", 1)), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := stage(dir, false); err == nil {
		t.Fatal("accepted changed collector command")
	}
}

func TestClaudeRequiresPluginBeforePrompt(t *testing.T) {
	s, writes := script(`{"type":"control_response","response":{"request_id":"startup","subtype":"success","response":{"plugins_applied":false}}}`)
	if err := (claudeSession{strict: true, plugin: staged{"example", "fixture"}}).turn(s, "private", &Result{}, &fs.Result{}); err == nil || strings.Contains(writes.String(), `"private"`) {
		t.Fatal("negative acknowledgement must withhold the prompt")
	}
}

func TestClaudeMatchesTopLevelRequests(t *testing.T) {
	s, _ := script(
		`{"type":"control_response","response":{"request_id":"startup","subtype":"success","response":{"plugins_applied":true}}}`,
		`{"type":"system","subtype":"init","session_id":"session","plugins":[{"name":"fancysauce-savings","path":"fixture"}]}`,
		`{"type":"assistant","session_id":"other","parent_tool_use_id":null,"request_id":"other"}`,
		`{"type":"assistant","session_id":"session","parent_tool_use_id":"tool","request_id":"nested"}`,
		`{"type":"assistant","session_id":"session","parent_tool_use_id":null,"request_id":"req-a"}`,
		`{"type":"result","subtype":"success","session_id":"session","result":"hello"}`,
	)
	var out Result
	var ids fs.Result
	home := t.TempDir()
	markSession(t, home, "fancysauce-savings-inline", "session")
	if err := (claudeSession{job: testJob(t, "install", nil), config: home}).turn(s, "prompt", &out, &ids); err != nil {
		t.Fatal(err)
	}
	if out.Text != "hello" || !json.Valid(out.Native) || ids.SessionID != "session" || !slices.Equal(ids.Requests, []fs.Request{{RequestID: "req-a"}}) {
		t.Fatal("wrong result or identities")
	}
}

func TestCodexTurn(t *testing.T) {
	const plugin = "fancysauce-savings@test"
	root := t.TempDir()
	markSession(t, root, "fancysauce-savings-test", "thread")
	path := filepath.Join(root, "hooks.json")
	command := `node "` + filepath.Join(root, "dist/agents/codex/collect.mjs") + `"`
	makeHook := func(name string) hook {
		return hook{Source: "plugin", PluginID: plugin, SourcePath: path, EventName: name, Enabled: true, HandlerType: "command", Command: command, TrustStatus: "trusted", Status: "completed"}
	}
	session, prompt := makeHook("sessionStart"), makeHook("userPromptSubmit")
	encode := func(v any) string {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	events := []string{
		`{"id":1,"result":{}}`,
		`{"id":2,"result":{"data":[{"hooks":` + encode([]hook{session, prompt}) + `,"errors":[]}]}}`,
		`{"id":3,"result":{"thread":{"id":"thread"},"modelProvider":"factory"}}`,
		`{"id":4,"result":{"data":[{"hooks":` + encode([]hook{session, prompt}) + `,"errors":[]}]}}`,
		`{"method":"hook/completed","params":{"threadId":"thread","turnId":"turn","run":` + encode(session) + `}}`,
		`{"id":5,"result":{"turn":{"id":"turn"}}}`,
		`{"method":"hook/completed","params":{"threadId":"thread","turnId":"turn","run":` + encode(prompt) + `}}`,
		`{"method":"rawResponse/completed","params":{"threadId":"thread","turnId":"ignored","responseId":"wrong"}}`,
		`{"method":"rawResponse/completed","params":{"threadId":"thread","turnId":"turn","responseId":"resp"}}`,
		`{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"turn","status":"completed","items":[{"type":"agentMessage","text":"hello"}]}}}`,
	}
	for _, tc := range []struct {
		name             string
		index            int
		old, new         string
		reject, withhold bool
	}{
		{name: "trusted"},
		{name: "untrusted", index: 1, old: "trusted", new: "untrusted", reject: true, withhold: true},
		{name: "modified", index: 3, old: "collect.mjs", new: "other.mjs", reject: true, withhold: true},
		{name: "failed hook", index: 6, old: "completed", new: "failed", reject: true},
		{name: "wrong thread", index: 6, old: `"thread"`, new: `"other"`, reject: true},
		{name: "no response ID", index: 8, old: "responseId", new: "itemId"},
		{name: "raw events disabled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lines := slices.Clone(events)
			lines[tc.index] = strings.ReplaceAll(lines[tc.index], tc.old, tc.new)
			s, writes := script(lines...)
			var out Result
			var ids fs.Result
			err := (&server{stream: s}).turn(Worker{Model: "test", Dir: root, RequireCollector: true}, codexCollector{plugin: plugin, home: root, job: testJob(t, "install", nil)}, "private", tc.name != "raw events disabled", &out, &ids)
			if (err != nil) != tc.reject || strings.Contains(writes.String(), `"private"`) == tc.withhold {
				t.Fatalf("error or prompt mismatch: %v", err)
			}
			if tc.reject && len(ids.Requests) > 0 {
				t.Fatal("claimed unverified response")
			}
			if tc.reject {
				return
			}
			if out.Text != "hello" || !json.Valid(out.Native) || ids.SessionID != "thread" {
				t.Fatal("unexpected response")
			}
			if tc.name == "trusted" {
				if !slices.Equal(ids.Requests, []fs.Request{{TurnID: "turn", ResponseID: "resp"}}) {
					t.Fatal(ids.Requests)
				}
			} else if len(ids.Requests) != 0 {
				t.Fatal("unexpected request")
			}
		})
	}
}

func TestWorkerIsolationAndCancellation(t *testing.T) {
	if os.Getenv("AGENT_TEST_CHILD") == "yes" {
		fmt.Println(os.Getenv("FANCYSAUCE_API_KEY") == "")
		_, _ = io.Copy(io.Discard, os.Stdin)
		return
	}
	t.Setenv("FANCYSAUCE_API_KEY", "fs_test_parent")
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	w := Worker{Home: t.TempDir(), Dir: t.TempDir(), Timeout: 10 * time.Second}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err = w.execute(ctx, bin, []string{"-test.run=^TestWorkerIsolationAndCancellation$"}, []string{"AGENT_TEST_CHILD=yes"}, func(s stream) error {
		var isolated bool
		if _, err := s.read(&isolated); err != nil {
			return err
		}
		if !isolated {
			t.Error("worker inherited SDK key")
		}
		cancel()
		_, err := s.read(&isolated)
		return err
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestRunDeliversFailedTurns(t *testing.T) {
	var received sync.Map
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b fs.Batch
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
			t.Error(err)
		}
		for _, event := range b.Events {
			received.Store(event.EventKey, event.Observation.Status)
		}
		w.WriteHeader(204)
	}))
	defer server.Close()
	c, err := fs.Init(fs.Config{APIKey: "fs_test", Endpoint: server.URL, Name: "scheduler"})
	if err != nil {
		t.Fatal(err)
	}
	f, err := c.Factory(fs.Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool", InstallID: "install"})
	if err != nil {
		t.Fatal(err)
	}
	dir, _, _ := claudeFixture(t)
	w := Worker{Home: t.TempDir(), Dir: t.TempDir(), Model: "test", APIKey: "provider", Executable: filepath.Join(t.TempDir(), "missing")}
	var keys []string
	for i, run := range []func(context.Context, fs.Job, fs.Step, string) (Result, error){
		Claude{Worker: w, PluginDirs: []string{dir}}.Run,
		Codex{Worker: w, PluginID: "fancysauce-savings@test"}.Run,
	} {
		out, err := run(t.Context(), f.Job("job"), fs.Step{Name: "build", Attempt: i + 1}, "hello")
		if !errors.Is(err, os.ErrNotExist) || len(out.Batch.Events) != 2 {
			t.Fatal("expected worker start failure and batch", err)
		}
		keys = append(keys, out.Batch.Events[1].EventKey)
	}
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		if status, _ := received.Load(key); status != "failed" {
			t.Error("missing failed turn", key)
		}
	}
}

func TestRunWithoutFactoryAttribution(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fixture requires a POSIX shell")
	}
	c, err := fs.Init(fs.Config{APIKey: "fs_test", DisableFactoryAttribution: true})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Shutdown(t.Context())
	f, err := c.Factory(fs.Deployment{})
	if err != nil {
		t.Fatal(err)
	}
	w := Worker{Home: t.TempDir(), Dir: t.TempDir(), Model: "test", APIKey: "provider", Executable: filepath.Join(t.TempDir(), "worker"), Ephemeral: true}
	const worker = `#!/bin/sh
set -eu
if env | grep -Eq '^(FANCYSAUCE_FACTORY_|SOUS_RUN_ID=|SOUS_LAUNCH_ID=)'; then exit 1; fi
read_frame() {
  IFS= read -r line
  case "$line" in *plugins*|*hooks/list*|*'"experimentalRawEvents":true'*) exit 1;; esac
  case "$line" in *"$1"*) ;; *) exit 1;; esac
}
if [ "$1" = app-server ]; then
  test -d "$CODEX_HOME"
  read_frame initialize
  echo '{"id":1,"result":{}}'
  read_frame initialized
  read_frame thread/start
  case "$line" in *'"ephemeral":true'*) ;; *) exit 1;; esac
  echo '{"id":2,"result":{"thread":{"id":"thread"},"modelProvider":"factory"}}'
  read_frame hello
  echo '{"id":3,"result":{"turn":{"id":"turn"}}}'
  echo '{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"turn","status":"completed","items":[{"type":"agentMessage","text":"answer"}]}}}'
else
  case "$*" in *--no-session-persistence*) ;; *) exit 1;; esac
  read_frame initialize
  echo '{"type":"control_response","response":{"request_id":"startup","subtype":"success","response":{}}}'
  read_frame hello
  echo '{"type":"system","subtype":"init","session_id":"session"}'
  echo '{"type":"result","subtype":"success","session_id":"session","result":"answer"}'
fi
`
	if err := os.WriteFile(w.Executable, []byte(worker), 0700); err != nil {
		t.Fatal(err)
	}
	for _, run := range []func(context.Context, fs.Job, fs.Step, string) (Result, error){
		Claude{Worker: w}.Run,
		Codex{Worker: w, PluginID: "unused"}.Run,
	} {
		out, err := run(t.Context(), f.Job(""), fs.Step{}, "hello")
		if err != nil || out.Text != "answer" || !json.Valid(out.Native) || len(out.Batch.Events)+len(out.Batch.Evidence) != 0 {
			t.Fatalf("unexpected result %+v or error %v", out, err)
		}
	}
}
