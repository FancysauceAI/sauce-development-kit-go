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
	// PluginDirs adds session-local plugins.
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
	config, err := w.configDir("CLAUDE_CONFIG_DIR", a.ConfigDir, ".claude")
	if err != nil {
		return out, err
	}
	args := []string{"--print", "--verbose", "--input-format", "stream-json", "--output-format", "stream-json",
		"--permission-prompts", "none", "--await-initialize"}
	if w.OutputSchema != nil {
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
	for _, dir := range a.PluginDirs {
		path, err := filepath.Abs(dir)
		if err != nil {
			return out, err
		}
		args = append(args, "--plugin-dir", path)
	}
	var cleanup error
	ctx, launch := worker.Prepare(ctx)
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
		if w.AppendSystemPrompt != "" {
			file, err := os.CreateTemp("", "agent-prompt-*")
			if err != nil {
				return fs.Result{}, err
			}
			defer os.Remove(file.Name())
			_, err = file.WriteString(w.AppendSystemPrompt)
			closeErr := file.Close()
			if err != nil || closeErr != nil {
				return fs.Result{}, errors.Join(err, closeErr)
			}
			args = append(args, "--append-system-prompt-file", file.Name())
		}
		var turnErr error
		turnErr, cleanup = w.executeTurn(ctx, "claude", args, env, launch.Started, func(s stream) error { return w.claudeTurn(s, prompt, &out) })
		return fs.Result{SessionID: out.SessionID}, turnErr
	})
	return out, withCleanup(err, cleanup)
}

type claudeFrame struct {
	Type, Subtype, Result string
	SessionID             string `json:"session_id"`
	RequestID             string `json:"request_id"`
	Error                 bool   `json:"is_error"`
	Request               struct{ Subtype string }
	Response              struct {
		RequestID string `json:"request_id"`
		Subtype   string
		Response  struct {
			ServersApplied bool `json:"mcp_servers_applied"`
		}
	}
}

func (w Worker) claudeTurn(s stream, prompt string, out *Result) error {
	init := map[string]any{"subtype": "initialize"}
	if w.MCPServers != nil {
		init["mcpServers"] = w.MCPServers
	}
	if err := s.send(map[string]any{"type": "control_request", "request_id": "startup", "request": init}); err != nil {
		return err
	}
	waiting := true
	var retryAt time.Time
	for {
		var f claudeFrame
		raw, err := s.read(&f)
		if err != nil {
			return err
		}
		switch f.Type {
		case "control_response":
			r := f.Response
			if !waiting || r.RequestID != "startup" || r.Subtype != "success" {
				return errors.New("agent: invalid Claude initialization")
			}
			if len(w.MCPServers) > 0 && !r.Response.ServersApplied {
				return errors.New("agent: Claude did not apply MCP servers")
			}
			waiting = false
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
				if waiting || f.SessionID == "" || out.SessionID != "" {
					return errors.New("agent: invalid Claude session")
				}
				if w.Resume != "" && f.SessionID != w.Resume {
					return errors.New("agent: Claude resumed a different session")
				}
				out.SessionID = f.SessionID
				fs.ReportProgress(s.ctx, fs.Result{SessionID: f.SessionID})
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
			if failure == nil {
				out.Output = final.Structured
				if out.Output == nil && json.Valid([]byte(out.Text)) {
					out.Output = json.RawMessage(out.Text)
				}
				if out.Output == nil && w.OutputSchema != nil {
					return &TurnError{Kind: MissingOutput, Message: "Claude returned no structured output"}
				}
			}
			return failure
		}
	}
}
