package agent

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
	"github.com/FancysauceAI/sauce-development-kit-go/internal/worker"
)

// Codex runs a turn through the local app server.
type Codex struct {
	Worker
	CodexHome, Sandbox string
	// AvoidProjectTrust starts or resumes the thread read-only and applies
	// Sandbox at turn start. It does not revoke existing project trust.
	AvoidProjectTrust bool
	// ServiceTier applies only to the new turn.
	ServiceTier string
	// Config supplies Codex -c overrides as TOML values. SDK settings take precedence.
	Config map[string]string `json:"-"`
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
	threadSandbox, turnPolicy := a.Sandbox, ""
	if a.AvoidProjectTrust {
		threadSandbox = "read-only"
		switch a.Sandbox {
		case "":
			if _, ok := a.Config["sandbox_mode"]; ok {
				return result, errors.New("agent: set Codex.Sandbox explicitly when using AvoidProjectTrust with sandbox_mode")
			}
		case "read-only":
		case "danger-full-access":
			turnPolicy = "dangerFullAccess"
		case "workspace-write":
			turnPolicy = "workspaceWrite"
		default:
			return result, errors.New("agent: unsupported Codex sandbox for read-only thread startup")
		}
	}
	var cleanup error
	ctx, launch := worker.Prepare(ctx)
	result.Batch, err = job.Codex(ctx, step, func(ctx context.Context, env []string) (fs.Result, error) {
		ctx, cancel := w.runContext(ctx)
		defer cancel()
		if err := os.MkdirAll(home, 0700); err != nil {
			return fs.Result{}, err
		}
		env = append(env, "CODEX_HOME="+home)
		args := []string{"app-server"}
		for _, key := range slices.Sorted(maps.Keys(a.Config)) {
			if key == "" || key != strings.TrimSpace(key) || strings.ContainsAny(key, "=\n\r") {
				return fs.Result{}, errors.New("agent: invalid Codex config key")
			}
			if key == "analytics.enabled" || key == "check_for_update_on_startup" ||
				(key == "model" && w.Model != "") || (key == "sandbox_mode" && threadSandbox != "") ||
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
		srv := server{sandbox: threadSandbox, turnPolicy: turnPolicy, tier: a.ServiceTier}
		var turnErr error
		turnErr, cleanup = w.executeTurn(ctx, "codex", args, env, launch.Started, func(s stream) error {
			srv.stream = s
			return srv.turn(w, prompt, &result)
		})
		if result.Native == nil {
			result.Native = srv.native
		}
		return fs.Result{SessionID: result.SessionID}, turnErr
	})
	return result, withCleanup(err, cleanup)
}

// config/read uses TOML names, while turn/start requires a complete camelCase
// policy. Distinguish explicit false and [] from missing permissions.
func workspacePermissions(policy map[string]any, raw json.RawMessage) error {
	var cfg struct {
		Network    *bool    `json:"network_access"`
		Roots      []string `json:"writable_roots"`
		ExcludeEnv *bool    `json:"exclude_tmpdir_env_var"`
		ExcludeTmp *bool    `json:"exclude_slash_tmp"`
	}
	if json.Unmarshal(raw, &cfg) != nil || cfg.Network == nil || cfg.Roots == nil || cfg.ExcludeEnv == nil || cfg.ExcludeTmp == nil {
		return errors.New("agent: cannot read all Codex sandbox_workspace_write permissions")
	}
	for _, root := range cfg.Roots {
		if !filepath.IsAbs(root) {
			return errors.New("agent: expected absolute Codex writable roots")
		}
	}
	policy["networkAccess"] = *cfg.Network
	policy["writableRoots"] = cfg.Roots
	policy["excludeTmpdirEnvVar"] = *cfg.ExcludeEnv
	policy["excludeSlashTmp"] = *cfg.ExcludeTmp
	return nil
}

func (s *server) turn(w Worker, prompt string, out *Result) error {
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
	method := "thread/start"
	params := map[string]any{"cwd": w.Dir}
	if w.Resume != "" {
		method = "thread/resume"
		params["threadId"] = w.Resume
		params["excludeTurns"] = true
	} else {
		params["ephemeral"] = w.Ephemeral
	}
	if w.AppendSystemPrompt != "" {
		params["developerInstructions"] = w.AppendSystemPrompt
	}
	if w.Model != "" {
		params["model"] = w.Model
	}
	if w.APIKey != "" {
		params["modelProvider"] = "factory"
	}
	if s.sandbox != "" {
		params["sandbox"] = s.sandbox
	}
	var policy map[string]any
	if s.turnPolicy != "" {
		policy = map[string]any{"type": s.turnPolicy}
	}
	if w.MCPServers != nil || s.turnPolicy == "workspaceWrite" {
		cfg, err := s.request("config/read", map[string]any{"cwd": w.Dir, "includeLayers": false})
		if err != nil {
			return err
		}
		if cfg.Config == nil {
			return errors.New("agent: missing Codex configuration")
		}
		if s.turnPolicy == "workspaceWrite" {
			if err := workspacePermissions(policy, cfg.Config.Workspace); err != nil {
				return err
			}
		}
		if w.MCPServers != nil {
			// Codex merges tables by name. Explicitly disable inherited entries
			// that are absent from the caller's set, including for an empty set.
			servers := maps.Clone(w.MCPServers)
			for name := range cfg.Config.Servers {
				if _, ok := servers[name]; !ok {
					servers[name] = map[string]any{"enabled": false}
				}
			}
			params["config"] = map[string]any{"mcp_servers": servers}
		}
	}
	start, err := s.request(method, params)
	if err != nil {
		return err
	}
	thread := start.Thread.ID
	if thread == "" || (w.Resume != "" && thread != w.Resume) || (w.APIKey != "" && start.ModelProvider != "factory") {
		return errors.New("agent: unexpected Codex thread or model provider")
	}
	out.SessionID = thread
	fs.ReportProgress(s.ctx, fs.Result{SessionID: thread})
	input := []any{map[string]any{"type": "text", "text": prompt, "text_elements": []any{}}}
	turnParams := map[string]any{"threadId": thread, "input": input}
	if policy != nil {
		turnParams["sandboxPolicy"] = policy
	}
	if w.OutputSchema != nil {
		turnParams["outputSchema"] = w.OutputSchema
	}
	if w.Effort != "" {
		turnParams["effort"] = w.Effort
	}
	if s.tier != "" {
		turnParams["serviceTierForTurn"] = s.tier
	}
	started, err := s.request("turn/start", turnParams)
	if err != nil {
		return err
	}
	turn := started.Turn.ID
	if turn == "" {
		return errors.New("agent: missing Codex turn ID")
	}
	var answer codexAnswer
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
		case "item/completed":
			if p.TurnID == turn {
				answer.add(p.Item)
			}
		case "turn/completed":
			var final struct {
				ID, Status string
				Items      []codexItem
				Error      *codexError
			}
			if err := json.Unmarshal(p.Turn, &final); err != nil {
				return errors.New("agent: invalid Codex turn")
			}
			if final.ID != turn {
				continue
			}
			out.Native = slices.Clone(p.Turn)
			for _, item := range final.Items {
				answer.add(item)
			}
			out.Text = answer.text
			if final.Status != "completed" {
				return final.Error.failure(s.retryAt)
			}
			if raw := json.RawMessage(out.Text); json.Valid(raw) {
				out.Output = raw
			}
			return nil
		}
	}
}
