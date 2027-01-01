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

// Codex requires a plugin installed and reviewed in the dedicated worker home.
// DisableRawEvents keeps session attribution without claiming response IDs.
type Codex struct {
	Worker
	PluginID         string
	DisableRawEvents bool
}

var pluginID = regexp.MustCompile(`^fancysauce-savings(-nightly|-preview)?@[a-z0-9._-]+$`)

// Run performs one read-only turn and returns the provider result and batch.
func (a Codex) Run(ctx context.Context, job fs.Job, step fs.Step, prompt string) (Result, error) {
	var result Result
	w, err := a.Worker.validate()
	if err != nil {
		return result, err
	}
	var plugin string
	if job.FactoryAttributionEnabled() {
		if !pluginID.MatchString(a.PluginID) {
			return result, errors.New("agent: expected a FancyTab Codex plugin ID")
		}
		plugin = a.PluginID
	}
	if w.BaseURL == "" {
		w.BaseURL = "https://api.openai.com/v1"
	}
	result.Batch, err = job.Codex(ctx, step, func(ctx context.Context, env []string) (fs.Result, error) {
		home := filepath.Join(w.Home, ".codex")
		if plugin == "" {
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
			return (&server{stream: s}).turn(w, plugin, prompt, !a.DisableRawEvents, &result, &ids)
		})
		return ids, err
	})
	return result, err
}

type hook struct {
	Source, SourcePath, EventName, PluginID string
	HandlerType, Command, Matcher           string
	TrustStatus, Status                     string
	DisplayOrder                            int
	Enabled, Async                          bool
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

func (r codexReply) required(plugin string) (map[string]hook, error) {
	if len(r.Data) != 1 || len(r.Data[0].Errors) != 0 {
		return nil, errors.New("agent: cannot verify Codex hooks")
	}
	found := map[string]hook{}
	for _, h := range r.Data[0].Hooks {
		if h.PluginID != plugin || h.Source != "plugin" || (h.EventName != "sessionStart" && h.EventName != "userPromptSubmit") {
			continue
		}
		want := `node "` + filepath.Join(filepath.Dir(h.SourcePath), "dist/agents/codex/collect.mjs") + `"`
		if _, ok := found[h.EventName]; ok || !filepath.IsAbs(h.SourcePath) || h.Command != want || !h.Enabled || h.Async || h.Matcher != "" || h.HandlerType != "command" {
			return nil, errors.New("agent: incompatible Codex hook")
		}
		if h.TrustStatus != "trusted" && h.TrustStatus != "managed" {
			return nil, errors.New("agent: untrusted Codex hook, review it with /hooks in the worker home")
		}
		found[h.EventName] = h
	}
	if len(found) != 2 {
		return nil, errors.New("agent: missing Codex factory hooks")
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
		Turn                         json.RawMessage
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

func (s *server) turn(w Worker, plugin, prompt string, rawEvents bool, out *Result, ids *fs.Result) error {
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
	if plugin != "" {
		list, err := s.request("hooks/list", map[string]any{"cwds": []string{w.Dir}})
		if err != nil {
			return err
		}
		reviewed, err = list.required(plugin)
		if err != nil {
			return err
		}
	} else {
		rawEvents = false
	}
	start, err := s.request("thread/start", map[string]any{
		"cwd": w.Dir, "model": w.Model, "modelProvider": "factory",
		"ephemeral": true, "sandbox": "read-only", "approvalPolicy": "never",
		"experimentalRawEvents": rawEvents,
	})
	if err != nil {
		return err
	}
	thread := start.Thread.ID
	if thread == "" || start.ModelProvider != "factory" {
		return errors.New("agent: unexpected Codex thread or model provider")
	}
	if plugin != "" {
		ids.SessionID = thread
		list, err := s.request("hooks/list", map[string]string{"threadId": thread})
		if err != nil {
			return err
		}
		hooks, err = list.required(plugin)
		if err != nil {
			return err
		}
		for event, h := range hooks {
			if reviewed[event].SourcePath != h.SourcePath {
				return errors.New("agent: Codex plugin changed during startup")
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
	var requests []fs.Request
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
			if !ok || p.TurnID != turn || r.Source != "plugin" || h.SourcePath != r.SourcePath || r.DisplayOrder != h.DisplayOrder {
				continue
			}
			if r.Status != "completed" {
				return errors.New("agent: Codex collector hook failed")
			}
			completed[r.EventName] = true
		case "rawResponse/completed":
			if rawEvents && p.TurnID == turn && p.ResponseID != "" {
				requests = append(requests, fs.Request{TurnID: turn, ResponseID: p.ResponseID})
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
			if len(completed) != len(hooks) {
				return errors.New("agent: missing Codex collector hook completion")
			}
			ids.Requests = requests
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
