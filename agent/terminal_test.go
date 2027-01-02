package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func testJob(t *testing.T, install string, warn func(string)) fs.Job {
	t.Helper()
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(204)
	}))
	t.Cleanup(receiver.Close)
	c, err := fs.Init(fs.Config{APIKey: "fs_test", Endpoint: receiver.URL, Name: "scheduler", Warn: warn})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Shutdown(context.Background()) })
	f, err := c.Factory(fs.Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool", InstallID: install})
	if err != nil {
		t.Fatal(err)
	}
	return f.Job("job")
}

type invocation struct {
	Args []string
	Env  map[string]string
	Dir  string
}

// The test binary doubles as both CLIs. A "read" line requires an SDK frame.
func TestMain(m *testing.M) {
	switch filepath.Base(os.Args[0]) {
	case "claude", "codex":
		fakeCLI()
		return
	}
	os.Exit(m.Run())
}

func fakeCLI() {
	if slices.Contains(os.Args, "list") {
		data, _ := os.ReadFile("installed")
		fmt.Println(string(data))
		return
	}
	dir, _ := os.Getwd()
	env := map[string]string{}
	for _, pair := range os.Environ() {
		k, v, _ := strings.Cut(pair, "=")
		env[k] = v
	}
	if filepath.Base(os.Args[0]) == "claude" && env["CLAUDE_CODE_PROVIDER_MANAGED_BY_HOST"] != "1" {
		data, _ := os.ReadFile(filepath.Join(env["CLAUDE_CONFIG_DIR"], "settings.json"))
		var settings struct{ Env map[string]string }
		if json.Unmarshal(data, &settings) == nil {
			maps.Copy(env, settings.Env)
		}
	}
	log, err := os.Create("invocation")
	if err != nil {
		panic(err)
	}
	defer log.Close()
	_ = json.NewEncoder(log).Encode(invocation{os.Args[1:], env, dir})
	var start struct {
		Request struct{ Plugins []struct{ Path string } }
	}
	in := bufio.NewScanner(os.Stdin)
	data, _ := os.ReadFile("dialogue")
	for line := range strings.Lines(string(data)) {
		switch strings.TrimSpace(line) {
		case "read":
			if !in.Scan() {
				return
			}
			fmt.Fprintln(log, in.Text())
			if strings.Contains(in.Text(), `"plugins":`) {
				_ = json.Unmarshal(in.Bytes(), &start)
			}
		case "collect", "inline":
			home, name, id := os.Getenv("CLAUDE_CONFIG_DIR"), "fancysauce-savings-test-market", "session"
			if strings.TrimSpace(line) == "inline" {
				name = "fancysauce-savings-inline"
			}
			if filepath.Base(os.Args[0]) == "codex" {
				home, name, id = os.Getenv("CODEX_HOME"), "fancysauce-savings-test", "thread"
			} else if home == "" {
				home = filepath.Join(os.Getenv("HOME"), ".claude")
			}
			if err := os.MkdirAll(filepath.Join(home, "plugins", "data", name, "state", "sessions", id), 0700); err != nil {
				panic(err)
			}
		case "large":
			fmt.Printf(`{"type":"user","method":"item/completed","params":{"threadId":"thread","turnId":"turn","item":{"type":"image","data":"%s"}}}`+"\n", strings.Repeat("a", 5<<20))
		case "hold":
			for {
				if _, err := os.Stat("release"); err == nil {
					break
				}
				time.Sleep(time.Millisecond)
			}
		case "wait":
			time.Sleep(time.Minute)
		case "install":
			path, _ := os.ReadFile("install-path")
			if err := os.WriteFile(string(path), []byte(`{"install_id":"new-install"}`), 0600); err != nil {
				panic(err)
			}
		default:
			if len(start.Request.Plugins) == 1 {
				line = strings.ReplaceAll(line, "$STAGED", start.Request.Plugins[0].Path)
			}
			fmt.Print(line)
		}
	}
}

func fakeBin(t *testing.T) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("fixture uses executable symlinks")
	}
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, name := range []string{"claude", "codex"} {
		if err := os.Symlink(bin, filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", dir)
	return dir
}

func put(t *testing.T, path, data string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
}

func recorded(t *testing.T, dir string) (invocation, string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "invocation"))
	if err != nil {
		t.Fatal(err)
	}
	head, frames, _ := strings.Cut(string(data), "\n")
	var inv invocation
	if err := json.Unmarshal([]byte(head), &inv); err != nil {
		t.Fatal(err)
	}
	return inv, frames
}

const claudeStart = `read
{"type":"control_response","response":{"request_id":"startup","subtype":"success","response":{}}}
`
const claudeDone = `{"type":"assistant","session_id":"session","request_id":"req","parent_tool_use_id":null}
{"type":"result","session_id":"session","subtype":"success","result":"done"}
`
const claudePlain = claudeStart + `read
{"type":"system","subtype":"init","session_id":"session","plugins":[{"name":"example","path":"example"}]}
` + claudeDone

const codexStart = `read
{"id":1,"result":{}}
read
read
`
const codexThread = `read
{"id":3,"result":{"thread":{"id":"thread"},"modelProvider":"openai"}}
read
`
const codexTurn = `read
{"id":5,"result":{"turn":{"id":"turn"}}}
`
const codexDone = `{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"turn","status":"completed","items":[{"type":"agentMessage","text":"done"}]}}}
`
const codexPlain = codexStart + `{"id":2,"result":{"data":[{"hooks":[]}]}}
` + codexThread + `{"id":4,"result":{"data":[{"hooks":[]}]}}
` + codexTurn + codexDone

var claudeArgs = []string{"--print", "--verbose", "--input-format", "stream-json", "--output-format", "stream-json", "--permission-prompts", "none", "--await-initialize"}
var codexArgs = []string{"app-server", "-c", "analytics.enabled=false", "-c", "check_for_update_on_startup=false"}
var step = fs.Step{Name: "build", LaunchID: "launch"}

func attempt(n int) fs.Step {
	s := step
	s.Attempt = n
	return s
}

func physicalDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

func terminal(t *testing.T) map[string]string {
	t.Helper()
	path, home := fakeBin(t), physicalDir(t)
	t.Chdir(physicalDir(t))
	t.Setenv("HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", filepath.Join(home, "custom-claude")+"/")
	t.Setenv("CODEX_HOME", filepath.Join(home, "custom-codex"))
	for _, key := range []string{"ANTHROPIC_API_KEY", "OPENAI_API_KEY", "FANCYSAUCE_API_KEY", "OTHER", "EXPLICIT"} {
		t.Setenv(key, "parent")
	}
	env := map[string]string{
		"HOME": home, "PATH": path, "FANCYSAUCE_FACTORY_NAMESPACE": "pool",
		"FANCYSAUCE_FACTORY_RUN_ENV": "SOUS_RUN_ID", "SOUS_RUN_ID": "job",
		"FANCYSAUCE_FACTORY_LAUNCH_ENV": "SOUS_LAUNCH_ID", "SOUS_LAUNCH_ID": "launch",
	}
	env["TMPDIR"] = t.TempDir()
	t.Setenv("TMPDIR", env["TMPDIR"])
	keys := []string{"SHELL", "USER", "LOGNAME"}
	if runtime.GOOS == "linux" {
		keys = append(keys, "XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS")
	}
	for _, key := range keys {
		t.Setenv(key, "example")
		env[key] = "example"
	}
	return env
}

func checkInvocation(t *testing.T, env map[string]string, args []string) string {
	t.Helper()
	inv, frames := recorded(t, ".")
	dir, _ := os.Getwd()
	if !slices.Equal(inv.Args, args) || inv.Dir != dir {
		t.Fatalf("unexpected args or cwd: %q %q", inv.Args, inv.Dir)
	}
	if !maps.Equal(inv.Env, env) {
		t.Fatalf("unexpected environment (keys %v)", slices.Sorted(maps.Keys(inv.Env)))
	}
	return frames
}

func TestTerminalDefaults(t *testing.T) {
	base := terminal(t)
	warnings := 0
	job := testJob(t, "", func(string) { warnings++ })
	for i := range 2 {
		for j, claude := range []bool{true, false} {
			env := maps.Clone(base)
			args, script, run := codexArgs, codexPlain, Codex{}.Run
			if claude {
				args, script, run = claudeArgs, claudePlain, Claude{}.Run
				env["CLAUDE_CONFIG_DIR"] = os.Getenv("CLAUDE_CONFIG_DIR")
				env["DISABLE_AUTOUPDATER"] = "1"
				env["CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC"] = "1"
			} else {
				env["CODEX_HOME"] = os.Getenv("CODEX_HOME")
			}
			put(t, "dialogue", script)
			out, err := run(t.Context(), job, attempt(2*i+j+1), "hello")
			if err != nil || out.Text != "done" || out.SessionID == "" || len(out.Batch.Events) != 2 || len(out.Batch.Evidence) != 0 || len(out.Batch.Events[0].Observation.Links) != 0 {
				t.Fatal("missing collector must keep only the step", out, err)
			}
			frames := checkInvocation(t, env, args)
			if !strings.Contains(frames, "hello") || strings.Contains(frames, `"plugins":`) {
				t.Fatal(frames)
			}
			if !claude {
				dir, _ := os.Getwd()
				want := fmt.Sprintf(`"params":{"cwd":%q,"ephemeral":false,"experimentalRawEvents":false}`, dir)
				if !strings.Contains(frames, want) {
					t.Fatal(frames)
				}
			}
		}
	}
	if warnings != 2 {
		t.Fatalf("got %d warnings, want one per CLI", warnings)
	}
}

func TestClaudeOverrides(t *testing.T) {
	env := terminal(t)
	job := testJob(t, "", nil)
	home, config, extra := physicalDir(t), t.TempDir(), t.TempDir()
	w := Worker{Home: home, Model: "test", APIKey: "explicit-key", BaseURL: "http://127.0.0.1:1", Ephemeral: true,
		Env: []string{"EXPLICIT", "OPENAI_API_KEY"}, MCPServers: map[string]map[string]any{"search": {"command": "search", "env": map[string]string{"TOKEN": "synthetic-token"}}}}
	a := Claude{Worker: w, ConfigDir: config, PluginDirs: []string{extra}, SettingSources: []string{"project", "local"}, Tools: []string{"Read", "Glob"}, MaxTurns: 3}
	put(t, "dialogue", strings.Replace(claudePlain, `"response":{}`, `"response":{"mcp_servers_applied":true}`, 1))
	if _, err := a.Run(t.Context(), job, step, "hello"); err != nil {
		t.Fatal(err)
	}
	env["HOME"], env["CLAUDE_CONFIG_DIR"] = home, config
	env["EXPLICIT"], env["OPENAI_API_KEY"] = "parent", "parent"
	env["CLAUDE_CODE_PROVIDER_MANAGED_BY_HOST"] = "1"
	env["ANTHROPIC_API_KEY"], env["ANTHROPIC_BASE_URL"] = "explicit-key", w.BaseURL
	env["CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC"], env["DISABLE_AUTOUPDATER"] = "1", "1"
	args := append(slices.Clone(claudeArgs), "--model", "test", "--max-turns", "3", "--setting-sources", "project,local", "--tools", "Read,Glob",
		"--strict-mcp-config", "--no-session-persistence", "--plugin-dir", extra)
	frames := checkInvocation(t, env, args)
	if !strings.Contains(frames, `"mcpServers":{"search":{"command":"search","env":{"TOKEN":"synthetic-token"}}}`) {
		t.Fatal("missing MCP initialization")
	}
	put(t, "dialogue", claudePlain)
	if _, err := a.Run(t.Context(), job, attempt(2), "withhold"); err == nil {
		t.Fatal("missing MCP acknowledgement")
	}
	if _, frames := recorded(t, "."); strings.Contains(frames, "withhold") {
		t.Fatal("prompt sent before MCP acknowledgement")
	}
	// Pinning only a home preserves the process's explicit CLI config.
	put(t, "dialogue", claudePlain)
	if _, err := (Claude{Worker: Worker{Home: home}}).Run(t.Context(), job, attempt(3), "hello"); err != nil {
		t.Fatal(err)
	}
	delete(env, "EXPLICIT")
	delete(env, "OPENAI_API_KEY")
	delete(env, "CLAUDE_CODE_PROVIDER_MANAGED_BY_HOST")
	delete(env, "ANTHROPIC_API_KEY")
	delete(env, "ANTHROPIC_BASE_URL")
	env["CLAUDE_CONFIG_DIR"] = os.Getenv("CLAUDE_CONFIG_DIR")
	checkInvocation(t, env, claudeArgs)
}

func TestCodexOverrides(t *testing.T) {
	env := terminal(t)
	job := testJob(t, "", nil)
	home, config := physicalDir(t), t.TempDir()
	w := Worker{Home: home, Model: "test", APIKey: "explicit-key", Ephemeral: true, Env: []string{"EXPLICIT"},
		MCPServers: map[string]map[string]any{"search": {"enabled_tools": []string{"lookup"}}}}
	a := Codex{Worker: w, CodexHome: config, Sandbox: "read-only", Config: map[string]string{"web_search": `"disabled"`, "features.shell_tool": "false", "analytics.enabled": "true", "sandbox_mode": `"workspace-write"`, "model": `"unused"`, "mcp_servers.search.enabled": "false"}}
	put(t, "dialogue", strings.Replace(codexMCP, `"openai"`, `"factory"`, 1))
	if _, err := a.Run(t.Context(), job, step, "hello"); err != nil {
		t.Fatal(err)
	}
	env["HOME"], env["CODEX_HOME"] = home, config
	env["EXPLICIT"], env["FACTORY_MODEL_KEY"] = "parent", "explicit-key"
	args := []string{"app-server", "-c", "features.shell_tool=false", "-c", `web_search="disabled"`}
	args = append(args, codexArgs[1:]...)
	args = append(args, "-c", `model_provider="factory"`, "-c", `model_providers.factory={name="Factory",base_url="https://api.openai.com/v1",env_key="FACTORY_MODEL_KEY",wire_api="responses"}`)
	frames := checkInvocation(t, env, args)
	dir, _ := os.Getwd()
	want := fmt.Sprintf(`"params":{"config":{"mcp_servers":{"other":{"enabled":false},"search":{"enabled_tools":["lookup"]}}},"cwd":%q,"ephemeral":true,"experimentalRawEvents":false,"model":"test","modelProvider":"factory","sandbox":"read-only"}`, dir)
	if !strings.Contains(frames, want) {
		t.Fatal(frames)
	}
	// Overriding the URL alone must keep the normal login.
	put(t, "dialogue", codexPlain)
	if _, err := (Codex{Worker: Worker{BaseURL: "http://localhost:1234", Env: []string{"OPENAI_API_KEY"}}}).Run(t.Context(), job, attempt(2), "hello"); err != nil {
		t.Fatal(err)
	}
	delete(env, "FACTORY_MODEL_KEY")
	delete(env, "EXPLICIT")
	env["OPENAI_API_KEY"] = "parent"
	env["HOME"], env["CODEX_HOME"] = os.Getenv("HOME"), os.Getenv("CODEX_HOME")
	checkInvocation(t, env, append(slices.Clone(codexArgs), "-c", `openai_base_url="http://localhost:1234"`))
}

func TestAgentRefusesPrompts(t *testing.T) {
	terminal(t)
	job := testJob(t, "", nil)
	put(t, "dialogue", strings.Replace(claudePlain, claudeDone, `{"type":"control_request","request_id":"check","request":{"subtype":"can_use_tool"}}
read
`+claudeDone, 1))
	out, err := (Claude{}).Run(t.Context(), job, step, "hello")
	_, frames := recorded(t, ".")
	if err != nil || out.Text != "done" || !strings.Contains(frames, `"behavior":"deny"`) || !strings.Contains(frames, `"request_id":"check"`) {
		t.Fatal(err, frames)
	}
	dialogue := strings.Replace(codexPlain, `{"id":5,`, `{"id":"early","method":"item/commandExecution/requestApproval","params":{}}
read
{"id":5,`, 1)
	var requests strings.Builder
	for i, method := range []string{"item/fileChange/requestApproval", "item/permissions/requestApproval", "mcpServer/elicitation/request", "item/tool/requestUserInput", "execCommandApproval", "applyPatchApproval", "item/tool/call", "unknown/request"} {
		fmt.Fprintf(&requests, "{\"id\":%d,\"method\":%q,\"params\":{}}\nread\n", 100+i, method)
	}
	put(t, "dialogue", strings.Replace(dialogue, codexDone, requests.String()+codexDone, 1))
	out, err = (Codex{}).Run(t.Context(), job, attempt(2), "hello")
	_, frames = recorded(t, ".")
	if err != nil || out.Text != "done" {
		t.Fatal(err, frames)
	}
	for _, want := range []string{`"id":"early","result":{"decision":"decline"}`, `"id":100,"result":{"decision":"decline"}`, `"id":101,"result":{"permissions":{},"scope":"turn"}`,
		`"id":102,"result":{"action":"decline"}`, `"id":103,"result":{"answers":{}}`, `"id":104,"result":{"decision":{"denied"`, `"id":105,"result":{"decision":{"denied"`,
		`"id":106,"result":{"contentItems":[],"success":false}`, `"code":-32601`} {
		if !strings.Contains(frames, want) {
			t.Fatalf("missing %s in %s", want, frames)
		}
	}
}

func TestClaudeProviderSettings(t *testing.T) {
	terminal(t)
	job := testJob(t, "", nil)
	put(t, filepath.Join(os.Getenv("CLAUDE_CONFIG_DIR"), "settings.json"), `{"env":{"ANTHROPIC_BASE_URL":"https://settings.example","ANTHROPIC_API_KEY":"settings-key"}}`)
	for i, w := range []Worker{{APIKey: "caller-key"}, {BaseURL: "https://caller.example"}, {}} {
		put(t, "dialogue", claudePlain)
		if _, err := (Claude{Worker: w}).Run(t.Context(), job, attempt(i+1), "hello"); err != nil {
			t.Fatal(err)
		}
		inv, _ := recorded(t, ".")
		key, url := w.APIKey, w.BaseURL
		if key == "" && url == "" {
			key, url = "settings-key", "https://settings.example"
		}
		if inv.Env["ANTHROPIC_API_KEY"] != key || inv.Env["ANTHROPIC_BASE_URL"] != url {
			t.Fatal("provider settings overrode host routing")
		}
	}
}

const codexMCP = codexStart + `{"id":2,"result":{"data":[{"hooks":[]}]}}
read
{"id":3,"result":{"config":{"mcp_servers":{"search":{"command":"lookup"},"other":{"command":"example"}}}}}
read
{"id":4,"result":{"thread":{"id":"thread"},"modelProvider":"openai"}}
read
{"id":5,"result":{"data":[{"hooks":[]}]}}
read
{"id":6,"result":{"turn":{"id":"turn"}}}
` + codexDone

func TestCodexEmptyMCPServers(t *testing.T) {
	terminal(t)
	job := testJob(t, "", nil)
	a := Codex{Worker: Worker{MCPServers: map[string]map[string]any{}}}
	put(t, "dialogue", codexMCP)
	if _, err := a.Run(t.Context(), job, step, "hello"); err != nil {
		t.Fatal(err)
	}
	_, frames := recorded(t, ".")
	if !strings.Contains(frames, `"method":"config/read"`) || !strings.Contains(frames, `"mcp_servers":{"other":{"enabled":false},"search":{"enabled":false}}`) || len(a.MCPServers) != 0 {
		t.Fatal("failed to replace inherited servers", frames)
	}
	put(t, "dialogue", strings.Replace(codexMCP, `"config":`, `"missing":`, 1))
	if _, err := a.Run(t.Context(), job, attempt(2), "withhold"); err == nil {
		t.Fatal("accepted missing config")
	}
}

func TestLargeToolFrame(t *testing.T) {
	terminal(t)
	job := testJob(t, "", nil)
	put(t, "dialogue", strings.Replace(claudePlain, claudeDone, "large\n"+claudeDone, 1))
	if out, err := (Claude{}).Run(t.Context(), job, step, "hello"); err != nil || out.Text != "done" {
		t.Fatal(err)
	}
	put(t, "dialogue", strings.Replace(codexPlain, `{"id":5,`, "large\n"+`{"id":5,`, 1))
	if out, err := (Codex{}).Run(t.Context(), job, attempt(2), "hello"); err != nil || out.Text != "done" {
		t.Fatal(err)
	}
}
