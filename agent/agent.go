// Package agent runs one Claude Code or Codex turn with an optional
// FancyTab collector. It never installs plugins or grants hook trust.
// The job client handles factory delivery.
package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

// Worker overrides the local CLI defaults for one invocation.
type Worker struct {
	// Start replaces local process creation, including Claude plugin discovery.
	Start func(context.Context, Command) (Process, error) `json:"-"`
	// Resume continues an existing session. It requires persistence.
	Resume string
	Effort string
	// AppendSystemPrompt augments the default instructions.
	AppendSystemPrompt string `json:"-"`
	// OutputSchema constrains the final answer and is validated locally.
	OutputSchema        json.RawMessage
	Home, Dir, Model    string
	APIKey              string `json:"-"`
	BaseURL, Executable string
	// Timeout limits a run. Zero uses only the caller’s context.
	Timeout time.Duration
	// Env names additional environment variables to inherit.
	Env []string
	// MCPServers supplies CLI-native server configurations. Nil keeps the CLI defaults.
	MCPServers map[string]map[string]any `json:"-"`
	// Ephemeral disables session persistence.
	Ephemeral bool
	// RequireCollector checks the collector before prompting and verifies the session after startup.
	RequireCollector bool
	// CollectorData selects one collector folder name under the CLI's plugins/data.
	CollectorData string
}

// Result keeps the provider output separate from the batch. Only Batch is
// suitable for ingestion, including when the call returns an error.
type Result struct {
	// Output contains only validated structured answers.
	Output json.RawMessage
	// Usage is keyed by the model that served each request in this turn.
	Usage map[string]Usage

	// Text is the final answer, excluding progress messages.
	Text      string
	SessionID string
	InstallID string
	Requests  []fs.Request
	// Plugins lists Claude plugin names or Codex plugin IDs with enabled hooks.
	Plugins []string
	Native  json.RawMessage
	Batch   fs.Batch
}

func (w Worker) validate() (Worker, error) {
	if w.CollectorData != "" && (!collectorData.MatchString(w.CollectorData) || !filepath.IsLocal(w.CollectorData)) {
		return w, errors.New("agent: expected a collector folder name under plugins/data")
	}
	if w.Resume != "" && (w.Ephemeral || !sessionName.MatchString(w.Resume) || !filepath.IsLocal(w.Resume)) {
		return w, errors.New("agent: resume requires a persistent session ID")
	}
	if w.Home == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return w, err
		}
		w.Home = home
	}
	for _, key := range w.Env {
		if key == "" || strings.ContainsAny(key, "=\x00") {
			return w, errors.New("agent: expected an environment variable name")
		}
	}
	if w.BaseURL != "" {
		u, err := url.Parse(w.BaseURL)
		if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return w, errors.New("agent: invalid provider URL")
		}
		local := u.Hostname() == "localhost" || u.Hostname() == "127.0.0.1" || u.Hostname() == "::1"
		if u.Scheme != "https" && !(u.Scheme == "http" && local) {
			return w, errors.New("agent: provider requires HTTPS outside loopback")
		}
	}
	for _, d := range []*string{&w.Home, &w.Dir} {
		abs, err := filepath.Abs(*d)
		if err != nil {
			return w, err
		}
		root, err := filepath.EvalSymlinks(abs)
		if err != nil {
			return w, err
		}
		info, err := os.Stat(root)
		if err != nil || !info.IsDir() {
			return w, errors.New("agent: expected worker directory")
		}
		*d = root
	}
	return w, nil
}

func (w Worker) runContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if w.Timeout > 0 {
		return context.WithTimeout(ctx, w.Timeout)
	}
	return context.WithCancel(ctx)
}

func (w Worker) configDir(key, override, folder string) (string, error) {
	if override == "" {
		override = os.Getenv(key)
	}
	if override == "" {
		return filepath.Join(w.Home, folder), nil
	}
	// Claude uses the original spelling of an absolute path for its login.
	if filepath.IsAbs(override) {
		return override, nil
	}
	return filepath.Abs(override)
}

func (w Worker) environment(extra []string) []string {
	keys := []string{"PATH", "USER", "LOGNAME", "SHELL", "TMPDIR"}
	switch runtime.GOOS {
	case "linux":
		keys = append(keys, "XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS")
	case "windows":
		keys = append(keys, "SYSTEMROOT", "PATHEXT", "TEMP", "TMP")
	}
	var env []string
	for _, key := range append(keys, w.Env...) {
		if value, ok := os.LookupEnv(key); ok {
			env = append(env, key+"="+value)
		}
	}
	env = append(env, "HOME="+w.Home)
	if runtime.GOOS == "windows" {
		env = append(env, "USERPROFILE="+w.Home)
	}
	return append(env, extra...)
}

var errWorkerClosed = errors.New("agent: worker closed before completing turn")

const maxFrame = 64 << 20

type stream struct {
	ctx   context.Context
	input io.Writer
	lines *bufio.Scanner
}

func (s stream) send(payload any) error {
	return json.NewEncoder(s.input).Encode(payload)
}

func (s stream) read(dst any) (json.RawMessage, error) {
	if !s.lines.Scan() {
		if err := s.lines.Err(); err != nil {
			return nil, err
		}
		return nil, errWorkerClosed
	}
	raw := s.lines.Bytes()
	if err := json.Unmarshal(raw, dst); err != nil {
		return nil, errors.New("agent: invalid worker frame")
	}
	return raw, nil
}

// A zero job still collects usage, without joining an enclosing factory step.
func collecting(job fs.Job) bool { return job == (fs.Job{}) || job.FactoryAttributionEnabled() }
