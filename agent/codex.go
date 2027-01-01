package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

// Codex verifies either a reviewed plugin or an operator-pinned managed hook.
// DisableRawEvents keeps session attribution without claiming response IDs.
type Codex struct {
	Worker
	PluginID string
	// ManagedHook is the absolute wrapper path in the system hook policy.
	// It is mutually exclusive with PluginID. The SDK never grants hook trust.
	ManagedHook      string
	DisableRawEvents bool
}

var pluginID = regexp.MustCompile(`^fancysauce-savings(-nightly|-preview|-staging)?@[a-z0-9._-]+$`)

var managedPath = regexp.MustCompile(`^/[a-zA-Z0-9_./+-]+$`)

type codexCollector struct {
	plugin, managed string
	requireStop     bool
}

func (c codexCollector) valid() bool {
	if c.managed == "" {
		return pluginID.MatchString(c.plugin)
	}
	return c.plugin == "" && managedPath.MatchString(c.managed) && filepath.Clean(c.managed) == c.managed && c.managed != "/"
}

// Run performs one read-only turn and returns the provider result and batch.
func (a Codex) Run(ctx context.Context, job fs.Job, step fs.Step, prompt string) (Result, error) {
	var result Result
	w, err := a.Worker.validate()
	if err != nil {
		return result, err
	}
	var collector codexCollector
	if job.FactoryAttributionEnabled() {
		collector = codexCollector{plugin: a.PluginID, managed: a.ManagedHook, requireStop: w.PersistSession}
		if !collector.valid() {
			return result, errors.New("agent: expected either a FancyTab Codex plugin ID or an absolute managed hook path")
		}
	}
	if w.BaseURL == "" {
		w.BaseURL = "https://api.openai.com/v1"
	}
	result.Batch, err = job.Codex(ctx, step, func(ctx context.Context, env []string) (fs.Result, error) {
		home := filepath.Join(w.Home, ".codex")
		if collector == (codexCollector{}) {
			if err := os.MkdirAll(home, 0700); err != nil {
				return fs.Result{}, err
			}
		}
		var ids fs.Result
		env = append(env, "CODEX_HOME="+home, "FACTORY_MODEL_KEY="+w.APIKey)
		provider := `{name="Factory",base_url=` + strconv.Quote(w.BaseURL) + `,env_key="FACTORY_MODEL_KEY",wire_api="responses"}`
		args := []string{
			"app-server", "-c", `model_provider="factory"`, "-c", "model_providers.factory=" + provider,
			"-c", "analytics.enabled=false", "-c", "check_for_update_on_startup=false",
		}
		err := w.execute(ctx, "codex", args, env, func(s stream) error {
			return (&server{stream: s}).turn(w, collector, prompt, !a.DisableRawEvents, &result, &ids)
		})
		return ids, err
	})
	return result, err
}

type hook struct {
	Source, SourcePath, EventName, PluginID         string
	HandlerType, Command, Matcher                   string
	TrustStatus, Status, CurrentHash, ExecutionMode string
	DisplayOrder                                    int
	Enabled, Async, IsManaged                       bool
}

type codexReply struct {
	ModelProvider string
	Thread        struct{ ID string }
	Turn          struct{ ID string }
	Data          []struct {
		Hooks  []hook
		Errors []json.RawMessage
	}
}

func (c codexCollector) matches(h hook) bool {
	if c.managed != "" {
		switch h.Source {
		case "system", "mdm", "cloudRequirements", "cloudManagedConfig", "legacyManagedConfigFile", "legacyManagedConfigMdm":
			return h.PluginID == "" && h.IsManaged && h.TrustStatus == "managed"
		}
		return false
	}
	return h.Source == "plugin" && h.PluginID == c.plugin && (h.TrustStatus == "trusted" || h.TrustStatus == "managed")
}

func (c codexCollector) command(h hook) bool {
	if c.managed != "" {
		event := strings.ToUpper(h.EventName[:1]) + h.EventName[1:]
		return h.Command == c.managed+" "+event
	}
	root := filepath.Dir(h.SourcePath)
	if h.Command == `node "`+filepath.Join(root, "dist/agents/codex/collect.mjs")+`"` {
		return true
	}
	return (h.Command == `bash "${CLAUDE_PLUGIN_ROOT}/bin/fancysauce" collect --agent codex` ||
		h.Command == `bash "`+filepath.Join(root, goLauncher)+`" collect --agent codex`) && checkGoBundle(root) == nil
}

func (r codexReply) required(collector codexCollector) (map[string]hook, error) {
	if len(r.Data) != 1 || len(r.Data[0].Errors) != 0 || !collector.valid() {
		return nil, errors.New("agent: cannot verify Codex hooks")
	}
	found := map[string]hook{}
	for _, h := range r.Data[0].Hooks {
		if h.EventName != "sessionStart" && h.EventName != "userPromptSubmit" && !(collector.requireStop && h.EventName == "stop") {
			continue
		}
		if collector.managed != "" {
			if !strings.HasPrefix(h.Command, collector.managed+" ") {
				continue
			}
		} else if h.Source != "plugin" || h.PluginID != collector.plugin {
			continue
		}
		if !collector.matches(h) {
			return nil, errors.New("agent: untrusted Codex hook, check the worker policy or /hooks")
		}
		if _, ok := found[h.EventName]; ok || !filepath.IsAbs(h.SourcePath) || !h.Enabled || h.Async || h.Matcher != "" || h.HandlerType != "command" || !collector.command(h) {
			return nil, errors.New("agent: incompatible Codex hook")
		}
		found[h.EventName] = h
	}
	if found["sessionStart"].Command == "" || found["userPromptSubmit"].Command == "" || (collector.requireStop && found["stop"].Command == "") {
		return nil, errors.New("agent: missing Codex factory hooks")
	}
	start := found["sessionStart"]
	for _, h := range found {
		if h.Source != start.Source || h.SourcePath != start.SourcePath || (collector.plugin != "" && h.Command != start.Command) {
			return nil, errors.New("agent: inconsistent Codex hook sources")
		}
	}
	return found, nil
}

type frame struct {
	ID     *int
	Method string
	Error  json.RawMessage
	Result *codexReply
	Params struct {
		ThreadID, TurnID, ResponseID string
		Run                          hook
		Turn, Usage, TokenUsage      json.RawMessage
	}
}

type server struct {
	stream
	sequence int
	early    []frame
}

func (s *server) request(method string, params any) (*codexReply, error) {
	s.sequence++
	if err := s.send(map[string]any{"id": s.sequence, "method": method, "params": params}); err != nil {
		return nil, err
	}
	buffered := 0
	for {
		var f frame
		raw, err := s.read(&f)
		if err != nil {
			return nil, err
		}
		if f.ID == nil {
			if method == "turn/start" {
				buffered += len(raw)
				if buffered > 4<<20 || len(s.early) >= 128 {
					return nil, errors.New("agent: excessive early Codex notifications")
				}
				s.early = append(s.early, f)
			}
			continue
		}
		if *f.ID != s.sequence || f.Method != "" || f.Error != nil || f.Result == nil {
			return nil, fmt.Errorf("agent: Codex rejected %s", method)
		}
		return f.Result, nil
	}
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
	var reviewed, hooks map[string]hook
	if collector != (codexCollector{}) {
		list, err := s.request("hooks/list", map[string]any{"cwds": []string{w.Dir}})
		if err != nil {
			return err
		}
		reviewed, err = list.required(collector)
		if err != nil {
			return err
		}
	} else {
		rawEvents = false
	}
	start, err := s.request("thread/start", map[string]any{
		"cwd": w.Dir, "model": w.Model, "modelProvider": "factory",
		"ephemeral": !w.PersistSession, "sandbox": "read-only", "approvalPolicy": "never",
		"experimentalRawEvents": rawEvents,
	})
	if err != nil {
		return err
	}
	thread := start.Thread.ID
	if thread == "" || start.ModelProvider != "factory" {
		return errors.New("agent: unexpected Codex thread or model provider")
	}
	if collector != (codexCollector{}) {
		ids.SessionID = thread
		list, err := s.request("hooks/list", map[string]string{"threadId": thread})
		if err != nil {
			return err
		}
		hooks, err = list.required(collector)
		if err != nil {
			return err
		}
		for event, h := range hooks {
			if reviewed[event] != h {
				return errors.New("agent: Codex hook changed during startup")
			}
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
	for {
		var f frame
		if len(s.early) > 0 {
			f = s.early[0]
			s.early = s.early[1:]
		} else if _, err := s.read(&f); err != nil {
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
			if !ok || p.TurnID != turn || r.Source != h.Source || h.SourcePath != r.SourcePath || r.DisplayOrder != h.DisplayOrder {
				continue
			}
			if r.Status != "completed" || (r.HandlerType != "" && r.HandlerType != "command") || r.ExecutionMode == "async" {
				return errors.New("agent: Codex collector hook failed")
			}
			completed[r.EventName] = true
		case "rawResponse/completed":
			if rawEvents && p.TurnID == turn {
				responses.add(turn, p.ResponseID, p.Usage)
			}
		case "thread/tokenUsage/updated":
			if rawEvents && p.TurnID == turn {
				responses.checkpoint(p.TokenUsage)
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
					return errors.New("agent: missing Codex collector hook completion")
				}
			}
			ids.Requests = responses.requests(thread, final.Status == "completed")
			out.Native = slices.Clone(p.Turn)
			var messages []string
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
