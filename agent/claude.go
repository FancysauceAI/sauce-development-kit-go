package agent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

// Claude mounts just the collector hooks from an operator-pinned local bundle.
// The bundle, including its collector files, must remain immutable during Run.
type Claude struct {
	Worker
	PluginDir string
}

const collector = "dist/agents/claude-code/collect.mjs"
const collectorArg = "${CLAUDE_PLUGIN_ROOT}/" + collector

const goLauncher = "bin/fancysauce"
const claudeGoCommand = `bash "${CLAUDE_PLUGIN_ROOT}/bin/fancysauce" collect --agent claude-code`

// The launcher silently skips platforms without a bundled collector.
func checkGoBundle(root string) error {
	exe := "fancysauce"
	if runtime.GOOS == "windows" {
		exe += ".exe"
	}
	for _, name := range []string{goLauncher, filepath.Join("bin", runtime.GOOS+"-"+runtime.GOARCH, exe)} {
		if err := checkCollector(root, name); err != nil {
			return err
		}
	}
	return nil
}

func checkCollector(root, name string) error {
	path := filepath.Join(root, name)
	entry, err := filepath.EvalSymlinks(path)
	if err != nil || entry != path {
		return errors.New("agent: missing or redirected collector")
	}
	info, err := os.Stat(entry)
	if err != nil || !info.Mode().IsRegular() {
		return errors.New("agent: expected collector file")
	}
	return nil
}

var pluginName = regexp.MustCompile(`^fancysauce-savings(-nightly|-preview|-staging)?$`)

type hookGroup struct {
	Matcher string
	Hooks   []struct {
		Type, Command string
		Args          []string
	}
}

type staged struct{ Name, Path string }

func stage(dir string, requireStop bool) (staged, error) {
	var plugin staged
	if dir == "" {
		return plugin, errors.New("agent: missing Claude plugin directory")
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return plugin, err
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return plugin, err
	}
	file, err := os.Open(filepath.Join(root, ".claude-plugin", "plugin.json"))
	if err != nil {
		return plugin, err
	}
	defer file.Close()
	var manifest struct {
		Name  string
		Hooks map[string][]hookGroup
	}
	if err = json.NewDecoder(io.LimitReader(file, 1<<20)).Decode(&manifest); err != nil || !pluginName.MatchString(manifest.Name) {
		return plugin, errors.New("agent: expected a FancyTab Claude manifest")
	}
	selected := map[string]any{}
	var folder string
	for event, groups := range manifest.Hooks {
		for _, group := range groups {
			if group.Matcher != "" {
				continue
			}
			for _, hook := range group.Hooks {
				if hook.Type != "command" {
					continue
				}
				command := map[string]any{"type": "command", "command": hook.Command}
				var dir string
				switch {
				case hook.Command == "node" && slices.Equal(hook.Args, []string{collectorArg}):
					dir = "dist"
					command["args"] = []string{collectorArg}
				case hook.Command == claudeGoCommand && len(hook.Args) == 0:
					dir = "bin"
				default:
					continue
				}
				if folder != "" && folder != dir {
					return plugin, errors.New("agent: inconsistent Claude collector formats")
				}
				folder = dir
				selected[event] = []any{map[string]any{"hooks": []any{command}}}
			}
		}
	}
	if selected["SessionStart"] == nil || selected["UserPromptSubmit"] == nil || (requireStop && selected["Stop"] == nil) {
		return plugin, errors.New("agent: missing Claude factory hooks")
	}
	if folder == "bin" {
		err = checkGoBundle(root)
	} else {
		err = checkCollector(root, collector)
	}
	if err != nil {
		return plugin, err
	}
	data, err := json.Marshal(map[string]any{"name": manifest.Name, "hooks": selected})
	if err != nil {
		return plugin, err
	}
	tmp, err := os.MkdirTemp("", "factory-plugin-")
	if err != nil {
		return plugin, err
	}
	defer func() {
		if plugin.Path == "" {
			os.RemoveAll(tmp)
		}
	}()
	if err = os.Symlink(filepath.Join(root, folder), filepath.Join(tmp, folder)); err != nil {
		return plugin, err
	}
	if err = os.Mkdir(filepath.Join(tmp, ".claude-plugin"), 0700); err != nil {
		return plugin, err
	}
	if err = os.WriteFile(filepath.Join(tmp, ".claude-plugin", "plugin.json"), data, 0600); err != nil {
		return plugin, err
	}
	path, err := filepath.EvalSymlinks(tmp)
	if err != nil {
		return plugin, err
	}
	plugin = staged{manifest.Name, path}
	return plugin, nil
}

// Run performs one tool-free turn and returns the provider result and batch.
func (a Claude) Run(ctx context.Context, job fs.Job, step fs.Step, prompt string) (Result, error) {
	var result Result
	w, err := a.Worker.validate()
	if err != nil {
		return result, err
	}
	var plugin staged
	if job.FactoryAttributionEnabled() {
		plugin, err = stage(a.PluginDir, w.PersistSession)
		if err != nil {
			return result, err
		}
		defer os.RemoveAll(plugin.Path)
	}
	result.Batch, err = job.Claude(ctx, step, func(ctx context.Context, env []string) (fs.Result, error) {
		var ids fs.Result
		env = append(env,
			"CLAUDE_CONFIG_DIR="+filepath.Join(w.Home, ".claude"),
			"ANTHROPIC_API_KEY="+w.APIKey,
			"CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1",
			"DISABLE_AUTOUPDATER=1",
		)
		if w.BaseURL != "" {
			env = append(env, "ANTHROPIC_BASE_URL="+w.BaseURL)
		}
		args := []string{
			"--print", "--verbose", "--input-format", "stream-json", "--output-format", "stream-json",
			"--model", w.Model, "--max-turns", "1",
			"--setting-sources", "", "--strict-mcp-config", "--permission-mode", "dontAsk",
			"--tools", "", "--await-initialize",
		}
		if !w.PersistSession {
			args = append(args, "--no-session-persistence")
		}
		err := w.execute(ctx, "claude", args, env, func(s stream) error { return claudeTurn(s, plugin, prompt, &result, &ids) })
		return ids, err
	})
	return result, err
}

type claudeFrame struct {
	Type, Subtype, Result, Outcome string
	SessionID                      string          `json:"session_id"`
	RequestID                      string          `json:"request_id"`
	Parent                         json.RawMessage `json:"parent_tool_use_id"`
	Error                          bool            `json:"is_error"`
	Plugins                        []staged
	Response                       struct {
		RequestID string `json:"request_id"`
		Subtype   string
		Response  struct {
			Applied bool `json:"plugins_applied"`
		}
	}
}

func claudeTurn(s stream, plugin staged, prompt string, out *Result, ids *fs.Result) error {
	collect := plugin.Path != ""
	init := map[string]any{"subtype": "initialize"}
	if collect {
		init["plugins"] = []any{map[string]any{"type": "local", "path": plugin.Path}}
	}
	if err := s.send(map[string]any{"type": "control_request", "request_id": "startup", "request": init}); err != nil {
		return err
	}
	ready := false
	var session string
	for {
		var f claudeFrame
		raw, err := s.read(&f)
		if err != nil {
			return err
		}
		switch f.Type {
		case "control_response":
			if ready || f.Response.RequestID != "startup" || f.Response.Subtype != "success" {
				return errors.New("agent: invalid Claude initialization")
			}
			if collect && !f.Response.Response.Applied {
				return errors.New("agent: Claude did not confirm the plugin")
			}
			ready = true
			message := map[string]string{"role": "user", "content": prompt}
			if err := s.send(map[string]any{"type": "user", "message": message, "parent_tool_use_id": nil}); err != nil {
				return err
			}
			if err := s.input.Close(); err != nil {
				return err
			}
		case "control_request":
			return errors.New("agent: unexpected Claude request")
		case "system":
			if collect && f.Subtype == "hook_response" && f.Outcome != "success" {
				return errors.New("agent: Claude hook failed")
			}
			if f.Subtype == "init" {
				if !ready || f.SessionID == "" || session != "" || (collect && !slices.Contains(f.Plugins, plugin)) {
					return errors.New("agent: missing Claude plugin or session")
				}
				session = f.SessionID
				if collect {
					ids.SessionID = session
				}
			}
		case "assistant":
			if collect && session != "" && f.SessionID == session && string(f.Parent) == "null" && f.RequestID != "" {
				ids.Requests = append(ids.Requests, fs.Request{RequestID: f.RequestID})
			}
		case "result":
			if session == "" || f.SessionID != session {
				return errors.New("agent: mismatched Claude result session")
			}
			out.Native = slices.Clone(raw)
			out.Text = f.Result
			if f.Error || f.Subtype != "success" {
				return errors.New("agent: Claude turn failed")
			}
			return nil
		}
	}
}
