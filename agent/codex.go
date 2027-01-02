package agent

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

// Codex uses the local app server and discovers trusted collector hooks.
// DisableRawEvents keeps session attribution without claiming response IDs.
type Codex struct {
	Worker
	CodexHome, Sandbox string
	// Config supplies Codex -c overrides as TOML values. SDK settings take precedence.
	Config   map[string]string `json:"-"`
	PluginID string
	// ManagedHook is the absolute wrapper path in the system hook policy.
	// It is mutually exclusive with PluginID. The SDK never grants hook trust.
	ManagedHook      string
	DisableRawEvents bool
}

// Run sends one prompt and returns the provider result and batch.
func (a Codex) Run(ctx context.Context, job fs.Job, step fs.Step, prompt string) (Result, error) {
	var result Result
	w, err := a.Worker.validate()
	if err != nil {
		return result, err
	}
	home, err := w.configDir("CODEX_HOME", a.CodexHome, ".codex")
	if err != nil {
		return result, err
	}
	collector := codexCollector{job: job, home: home, plugin: a.PluginID, managed: a.ManagedHook, requireStop: !w.Ephemeral}
	if collecting(job) && (a.PluginID != "" || a.ManagedHook != "") && !collector.valid() {
		return result, errors.New("agent: expected a collector plugin ID or an absolute managed hook path")
	}
	step.DeferLaunch = true
	result.Batch, err = job.Codex(ctx, step, func(ctx context.Context, env []string) (fs.Result, error) {
		ctx, cancel := w.runContext(ctx)
		defer cancel()
		ids := fs.Result{NoCollector: true}
		if err := os.MkdirAll(home, 0700); err != nil {
			return ids, err
		}
		env = append(env, "CODEX_HOME="+home)
		args := []string{"app-server"}
		for _, key := range slices.Sorted(maps.Keys(a.Config)) {
			if key == "" || key != strings.TrimSpace(key) || strings.ContainsAny(key, "=\n\r") {
				return ids, errors.New("agent: invalid Codex config key")
			}
			if key == "analytics.enabled" || key == "check_for_update_on_startup" ||
				(key == "model" && w.Model != "") || (key == "sandbox_mode" && a.Sandbox != "") ||
				(key == "openai_base_url" && w.BaseURL != "") ||
				(w.APIKey != "" && (key == "model_provider" || key == "model_providers.factory")) ||
				(w.MCPServers != nil && (key == "mcp_servers" || strings.HasPrefix(key, "mcp_servers."))) {
				continue
			}
			args = append(args, "-c", key+"="+a.Config[key])
		}
		args = append(args, "-c", "analytics.enabled=false", "-c", "check_for_update_on_startup=false")
		if w.APIKey != "" {
			env = append(env, "FACTORY_MODEL_KEY="+w.APIKey)
			base := w.BaseURL
			if base == "" {
				base = "https://api.openai.com/v1"
			}
			provider := `{name="Factory",base_url=` + strconv.Quote(base) + `,env_key="FACTORY_MODEL_KEY",wire_api="responses"}`
			args = append(args, "-c", `model_provider="factory"`, "-c", "model_providers.factory="+provider)
		} else if w.BaseURL != "" {
			args = append(args, "-c", "openai_base_url="+strconv.Quote(w.BaseURL))
		}
		err := w.execute(ctx, "codex", args, env, func(s stream) error {
			return (&server{stream: s, sandbox: a.Sandbox}).turn(w, collector, prompt, !a.DisableRawEvents, &result, &ids)
		})
		result.InstallID, result.Requests = ids.InstallID, ids.Requests
		return ids, err
	})
	return result, err
}

func (s *server) turn(w Worker, collector codexCollector, prompt string, rawEvents bool, out *Result, ids *fs.Result) error {
	_, err := s.request("initialize", map[string]any{
		"clientInfo":   map[string]string{"name": "factory_agent", "version": "0.1.0"},
		"capabilities": map[string]bool{"experimentalApi": true},
	})
	if err != nil {
		return err
	}
	if err = s.send(map[string]any{"method": "initialized", "params": struct{}{}}); err != nil {
		return err
	}
	enabled := collecting(collector.job)
	var reviewed, hooks map[string]hook
	if enabled {
		list, err := s.request("hooks/list", map[string]any{"cwds": []string{w.Dir}})
		if err != nil {
			return err
		}
		reviewed, err = list.required(collector)
		if err != nil && w.RequireCollector {
			return err
		}
	}
	rawEvents = rawEvents && reviewed != nil
	params := map[string]any{"cwd": w.Dir, "ephemeral": w.Ephemeral, "experimentalRawEvents": rawEvents}
	if w.Model != "" {
		params["model"] = w.Model
	}
	if w.APIKey != "" {
		params["modelProvider"] = "factory"
	}
	if s.sandbox != "" {
		params["sandbox"] = s.sandbox
	}
	if w.MCPServers != nil {
		// Codex merges tables by name. Explicitly disable inherited entries
		// that are absent from the caller's set, including for an empty set.
		cfg, err := s.request("config/read", map[string]any{"cwd": w.Dir, "includeLayers": false})
		if err != nil {
			return err
		}
		if cfg.Config == nil {
			return errors.New("agent: missing Codex configuration")
		}
		servers := maps.Clone(w.MCPServers)
		for name := range cfg.Config.Servers {
			if _, ok := servers[name]; !ok {
				servers[name] = map[string]any{"enabled": false}
			}
		}
		params["config"] = map[string]any{"mcp_servers": servers}
	}
	start, err := s.request("thread/start", params)
	if err != nil {
		return err
	}
	thread := start.Thread.ID
	if thread == "" || (w.APIKey != "" && start.ModelProvider != "factory") {
		return errors.New("agent: unexpected Codex thread or model provider")
	}
	out.SessionID = thread
	if enabled {
		list, err := s.request("hooks/list", map[string]string{"threadId": thread})
		if err != nil {
			return err
		}
		for _, group := range list.Data {
			for _, h := range group.Hooks {
				if h.PluginID != "" && h.Enabled && !slices.Contains(out.Plugins, h.PluginID) {
					out.Plugins = append(out.Plugins, h.PluginID)
				}
			}
		}
		hooks, err = list.required(collector)
		if err != nil || !maps.Equal(reviewed, hooks) {
			if w.RequireCollector {
				return errors.New("agent: Codex hooks unavailable or changed during startup")
			}
			hooks = nil
		}
	}
	input := []any{map[string]any{"type": "text", "text": prompt, "text_elements": []any{}}}
	started, err := s.request("turn/start", map[string]any{"threadId": thread, "input": input})
	if err != nil {
		return err
	}
	turn := started.Turn.ID
	if turn == "" {
		return errors.New("agent: missing Codex turn ID")
	}
	completed := map[string]bool{}
	var responses codexResponses
	// Only the completed turn can establish the collector UUIDs. Preserve
	// native IDs on an interrupted stream, without publishing them early.
	defer func() {
		if hooks != nil && ids.InstallID != "" && ids.NoCollector && len(responses.native) > 0 {
			ids.SessionID, ids.Requests, ids.NoCollector = thread, responses.native, false
		}
	}()
	var messages []string
	for {
		var f frame
		if len(s.early) > 0 {
			f = s.early[0]
			s.early = s.early[1:]
		} else if _, err := s.next(&f); err != nil {
			return err
		}
		if f.ID != nil {
			return errors.New("agent: unexpected Codex request")
		}
		p := f.Params
		if p.ThreadID != thread {
			continue
		}
		switch f.Method {
		case "hook/completed":
			r := p.Run
			h, ok := hooks[r.EventName]
			if !ok || (p.TurnID != turn && !(p.TurnID == "" && r.EventName == "sessionStart")) || r.Source != h.Source || h.SourcePath != r.SourcePath || r.DisplayOrder != h.DisplayOrder {
				continue
			}
			if r.Status != "completed" || (r.HandlerType != "" && r.HandlerType != "command") || r.ExecutionMode == "async" {
				hooks = nil
				if w.RequireCollector {
					return errors.New("agent: Codex collector hook failed")
				}
				continue
			}
			completed[r.EventName] = true
			if r.EventName == "sessionStart" {
				ids.InstallID = sessionInstall(collector.job, collector.home, thread)
				if ids.InstallID != "" {
					fs.ReportProgress(s.ctx, fs.Result{InstallID: ids.InstallID, SessionID: thread})
				}
			}
		case "rawResponse/completed":
			if rawEvents && p.TurnID == turn {
				responses.add(turn, p.ResponseID, p.Usage)
			}
		case "thread/tokenUsage/updated":
			if rawEvents && p.TurnID == turn {
				responses.checkpoint(p.TokenUsage)
			}
		case "item/completed":
			if p.TurnID == turn && p.Item.Type == "agentMessage" {
				messages = append(messages, p.Item.Text)
			}
		case "turn/completed":
			var final struct {
				ID, Status string
				Items      []struct{ Type, Text string }
			}
			if err := json.Unmarshal(p.Turn, &final); err != nil {
				return errors.New("agent: invalid Codex turn")
			}
			if final.ID != turn {
				continue
			}
			for event := range hooks {
				// A failed turn may not invoke Stop. Keep any native response IDs.
				if !completed[event] && (event != "stop" || final.Status == "completed") {
					hooks = nil
					if w.RequireCollector {
						return errors.New("agent: missing Codex collector hook completion")
					}
					break
				}
			}
			if hooks != nil {
				if ids.InstallID == "" {
					ids.InstallID = sessionInstall(collector.job, collector.home, thread)
				}
				if ids.InstallID == "" && w.RequireCollector {
					return errors.New("agent: unverified Codex collector session")
				}
				if ids.InstallID != "" {
					ids.NoCollector = false
					ids.SessionID = thread
					ids.Requests = responses.requests(thread, final.Status == "completed")
				}
			}
			out.Native = slices.Clone(p.Turn)
			if len(final.Items) > 0 {
				messages = nil
			}
			for _, item := range final.Items {
				if item.Type == "agentMessage" {
					messages = append(messages, item.Text)
				}
			}
			out.Text = strings.Join(messages, "\n")
			if final.Status != "completed" {
				return errors.New("agent: Codex turn failed")
			}
			return nil
		}
	}
}
