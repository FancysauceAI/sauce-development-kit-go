package agent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
	"github.com/FancysauceAI/sauce-development-kit-go/internal/worker"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Claude runs Claude Code with the user's configuration unless overridden.
type Claude struct {
	Worker
	ConfigDir string
	// Nil keeps the CLI default. An empty slice selects none.
	SettingSources, Tools []string
	// Permission rules apply independently of the available Tools.
	AllowedTools, DisallowedTools []string
	PermissionMode                string
	// PluginDirs adds session-local plugins. Collector bundles are staged hooks-only.
	PluginDirs []string
	MaxTurns   int
}

// Run sends one prompt and returns the provider result and batch.
func (a Claude) Run(ctx context.Context, job fs.Job, step fs.Step, prompt string) (Result, error) {
	var out Result
	w, err := a.Worker.validate()
	if err != nil {
		return out, err
	}
	a.Worker = w
	config, err := w.configDir("CLAUDE_CONFIG_DIR", a.ConfigDir, ".claude")
	if err != nil {
		return out, err
	}
	args := []string{"--print", "--verbose", "--input-format", "stream-json", "--output-format", "stream-json",
		"--permission-prompts", "none", "--await-initialize"}
	schema, err := compileSchema(w.OutputSchema)
	if err != nil {
		return out, err
	}
	if schema != nil {
		args = append(args, "--json-schema", string(w.OutputSchema))
	}
	if w.Effort != "" {
		args = append(args, "--effort", w.Effort)
	}
	if w.Resume != "" {
		args = append(args, "--resume", w.Resume)
	}
	if a.PermissionMode != "" {
		args = append(args, "--permission-mode", a.PermissionMode)
	}
	if len(a.AllowedTools) > 0 {
		args = append(args, "--allowedTools")
		args = append(args, a.AllowedTools...)
	}
	if len(a.DisallowedTools) > 0 {
		args = append(args, "--disallowedTools")
		args = append(args, a.DisallowedTools...)
	}
	if w.Model != "" {
		args = append(args, "--model", w.Model)
	}
	if a.MaxTurns < 0 {
		return out, errors.New("agent: invalid Claude turn limit")
	}
	if a.MaxTurns > 0 {
		args = append(args, "--max-turns", strconv.Itoa(a.MaxTurns))
	}
	if a.SettingSources != nil {
		args = append(args, "--setting-sources", strings.Join(a.SettingSources, ","))
	}
	if a.Tools != nil {
		args = append(args, "--tools", strings.Join(a.Tools, ","))
	}
	if w.MCPServers != nil {
		args = append(args, "--strict-mcp-config")
	}
	if w.Ephemeral {
		args = append(args, "--no-session-persistence")
	}
	var pinned string
	for _, dir := range a.PluginDirs {
		path, err := filepath.Abs(dir)
		if err != nil {
			return out, err
		}
		if collectorFolder(path) {
			if pinned == "" {
				pinned = path
			}
			continue
		}
		args = append(args, "--plugin-dir", path)
	}
	var cleanup error
	ctx, launch := worker.Prepare(ctx)
	step.DeferLaunch = true
	out.Batch, err = job.Claude(ctx, step, func(ctx context.Context, env []string) (fs.Result, error) {
		ctx, cancel := w.runContext(ctx)
		defer cancel()
		env = append(env, "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1", "DISABLE_AUTOUPDATER=1")
		if a.ConfigDir != "" || os.Getenv("CLAUDE_CONFIG_DIR") != "" {
			env = append(env, "CLAUDE_CONFIG_DIR="+config)
		}
		if w.APIKey != "" || w.BaseURL != "" {
			env = append(env, "CLAUDE_CODE_PROVIDER_MANAGED_BY_HOST=1")
		}
		if w.APIKey != "" {
			env = append(env, "ANTHROPIC_API_KEY="+w.APIKey)
		}
		if w.BaseURL != "" {
			env = append(env, "ANTHROPIC_BASE_URL="+w.BaseURL)
		}
		state := claudeSession{schema: schema, resume: w.Resume, servers: w.MCPServers, job: job, config: config, strict: w.RequireCollector && collecting(job)}
		if collecting(job) && pinned != "" {
			loaded, listErr := a.installed(ctx, env)
			var launchErr *TurnError
			if listErr != nil && (state.strict || ctx.Err() != nil || (errors.As(listErr, &launchErr) && launchErr.Kind == ProcessExit)) {
				return fs.Result{NoCollector: true}, listErr
			}
			if listErr == nil && !loaded {
				plugin, stageErr := stage(pinned, !w.Ephemeral)
				if stageErr != nil && state.strict {
					return fs.Result{NoCollector: true}, stageErr
				}
				state.plugin = plugin
				if plugin.Path != "" {
					defer os.RemoveAll(plugin.Path)
				}
			}
		}
		ids := fs.Result{NoCollector: true}
		if w.AppendSystemPrompt != "" {
			file, err := os.CreateTemp("", "agent-prompt-*")
			if err != nil {
				return ids, err
			}
			defer os.Remove(file.Name())
			_, err = file.WriteString(w.AppendSystemPrompt)
			closeErr := file.Close()
			if err != nil || closeErr != nil {
				return ids, errors.Join(err, closeErr)
			}
			args = append(args, "--append-system-prompt-file", file.Name())
		}
		state.proof = sessionProof{data: w.CollectorData, launch: launch}
		if collecting(job) && w.Resume != "" {
			release, err := state.proof.beginResume(config, w.Resume)
			if err != nil {
				return ids, err
			}
			defer release()
		}
		var turnErr error
		turnErr, cleanup = w.executeTurn(ctx, "claude", args, env, launch.Started, func(s stream) error { return state.turn(s, prompt, &out, &ids) })
		out.InstallID, out.Requests = ids.InstallID, ids.Requests
		return ids, turnErr
	})
	return out, withCleanup(err, cleanup)
}

type claudeSession struct {
	schema  *jsonschema.Schema
	resume  string
	proof   sessionProof
	servers map[string]map[string]any
	job     fs.Job
	config  string
	strict  bool
	plugin  staged
}

type claudeFrame struct {
	Type, Subtype, Result, Model string
	SessionID                    string          `json:"session_id"`
	RequestID                    string          `json:"request_id"`
	Parent                       json.RawMessage `json:"parent_tool_use_id"`
	Error                        bool            `json:"is_error"`
	Plugins                      []claudePlugin
	Request                      struct{ Subtype string }
	Response                     struct {
		RequestID string `json:"request_id"`
		Subtype   string
		Response  struct {
			Applied        bool `json:"plugins_applied"`
			ServersApplied bool `json:"mcp_servers_applied"`
			Plugins        []claudePlugin
		}
	}
}

func (c claudeSession) turn(s stream, prompt string, out *Result, ids *fs.Result) error {
	init := map[string]any{"subtype": "initialize"}
	if c.servers != nil {
		init["mcpServers"] = c.servers
	}
	if c.plugin.Path != "" {
		init["plugins"] = []any{map[string]any{"type": "local", "path": c.plugin.Path}}
	}
	control := func(id string, request any) error {
		return s.send(map[string]any{"type": "control_request", "request_id": id, "request": request})
	}
	if err := control("startup", init); err != nil {
		return err
	}
	waiting := "startup"
	var verified, loaded claudePlugin
	var rejected bool
	var retryAt time.Time
	var model string
	seen := make(map[string]bool)
	for {
		var f claudeFrame
		raw, err := s.read(&f)
		if err != nil {
			return err
		}
		switch f.Type {
		case "control_response":
			r := f.Response
			if waiting == "" || r.RequestID != waiting || r.Subtype != "success" {
				return errors.New("agent: invalid Claude initialization")
			}
			if waiting == "startup" && len(c.servers) > 0 && !r.Response.ServersApplied {
				return errors.New("agent: Claude did not apply MCP servers")
			}
			if waiting == "startup" && c.plugin.Path != "" && !r.Response.Applied {
				rejected = true
				if c.strict {
					return errors.New("agent: Claude did not confirm the plugin")
				}
			}
			if waiting == "startup" && c.strict {
				waiting = "collector"
				if err := control(waiting, map[string]string{"subtype": "reload_plugins"}); err != nil {
					return err
				}
				continue
			}
			if c.strict {
				verified = c.collector(r.Response.Plugins)
				if verified.Name == "" {
					return errors.New("agent: missing Claude collector")
				}
			}
			waiting = ""
			message := map[string]string{"role": "user", "content": prompt}
			if err := s.send(map[string]any{"type": "user", "message": message, "parent_tool_use_id": nil}); err != nil {
				return err
			}
		case "control_request":
			reply := map[string]any{"subtype": "error", "request_id": f.RequestID, "error": "No user is available"}
			if f.Request.Subtype == "can_use_tool" {
				reply = map[string]any{"subtype": "success", "request_id": f.RequestID, "response": map[string]string{"behavior": "deny", "message": "No user is available"}}
			}
			if err := s.send(map[string]any{"type": "control_response", "response": reply}); err != nil {
				return err
			}
		case "rate_limit_event":
			var event struct {
				Info struct {
					ResetsAt int64
					Status   string
				} `json:"rate_limit_info"`
			}
			if json.Unmarshal(raw, &event) == nil && event.Info.Status == "rejected" && event.Info.ResetsAt > 0 {
				retryAt = time.Unix(event.Info.ResetsAt, 0).UTC()
			}
		case "system":
			if f.Subtype == "init" {
				if waiting != "" || f.SessionID == "" || out.SessionID != "" {
					return errors.New("agent: invalid Claude session")
				}
				if c.resume != "" && f.SessionID != c.resume {
					return errors.New("agent: Claude resumed a different session")
				}
				out.SessionID = f.SessionID
				model = f.Model
				for _, p := range f.Plugins {
					out.Plugins = append(out.Plugins, p.Name)
				}
				if collecting(c.job) {
					loaded = c.collector(f.Plugins)
					if c.strict && loaded != verified {
						return errors.New("agent: Claude collector changed during startup")
					}
					if loaded.Name != "" && !rejected {
						if strings.HasPrefix(loaded.Source, loaded.Name+"@") {
							c.proof.plugin = loaded.Source
						}
						ids.InstallID = c.proof.installation(c.job, c.config, out.SessionID)
						ids.NoCollector = ids.InstallID == ""
						ids.SessionID = out.SessionID
						fs.ReportProgress(s.ctx, *ids)
					}
				}
			}
		case "assistant":
			if collecting(c.job) && out.SessionID != "" && f.SessionID == out.SessionID && string(f.Parent) == "null" && f.RequestID != "" && !seen[f.RequestID] {
				seen[f.RequestID] = true
				request := fs.Request{RequestID: f.RequestID}
				ids.Requests = append(ids.Requests, request)
				if !ids.NoCollector && ids.SessionID != "" {
					fs.ReportProgress(s.ctx, fs.Result{Requests: []fs.Request{request}})
				}
			}
		case "result":
			out.Native = slices.Clone(raw)
			var final claudeResult
			if err := json.Unmarshal(raw, &final); err != nil {
				return errors.New("agent: invalid Claude result")
			}
			failure := final.failure(f, retryAt)
			if out.SessionID == "" && failure != nil {
				return failure
			}
			if out.SessionID == "" || f.SessionID != out.SessionID {
				return errors.New("agent: mismatched Claude result session")
			}
			out.Text = f.Result
			out.Usage = final.usage(model)
			if ids.SessionID != "" && ids.InstallID == "" {
				ids.InstallID = c.proof.installation(c.job, c.config, out.SessionID)
				ids.NoCollector = ids.InstallID == ""
			}
			if failure != nil {
				return failure
			}
			if c.strict && ids.NoCollector {
				return errors.New("agent: unverified Claude collector session")
			}
			return out.answer(c.schema, final.Structured)
		}
	}
}
