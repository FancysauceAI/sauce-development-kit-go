// Package agent runs one Claude Code or Codex turn with an optional
// FancyTab collector. It never installs plugins or grants trust.
// The job client handles factory delivery.
package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

// Worker overrides the local CLI defaults for one invocation.
type Worker struct {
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
	// RequireCollector fails before prompting if the collector cannot be verified.
	RequireCollector bool
}

// Result keeps the provider output separate from the batch. Only Batch is
// suitable for ingestion, including when the call returns an error.
type Result struct {
	Text      string
	SessionID string
	// Plugins lists Claude plugin names or Codex plugin IDs with enabled hooks.
	Plugins []string
	Native  json.RawMessage
	Batch   fs.Batch
}

func (w Worker) validate() (Worker, error) {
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

func installID(dir, name string) string {
	if name == "" {
		return ""
	}
	path := filepath.Join(dir, "plugins", "data", name, "install.json")
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 64<<10 {
		return ""
	}
	file, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer file.Close()
	var data struct {
		ID string `json:"install_id"`
	}
	raw, err := io.ReadAll(io.LimitReader(file, (64<<10)+1))
	if err != nil || len(raw) > 64<<10 || json.Unmarshal(raw, &data) != nil {
		return ""
	}
	return data.ID
}

type stream struct {
	ctx   context.Context
	input io.WriteCloser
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
		return nil, errors.New("agent: worker closed before completing turn")
	}
	raw := s.lines.Bytes()
	if err := json.Unmarshal(raw, dst); err != nil {
		return nil, errors.New("agent: invalid worker frame")
	}
	return raw, nil
}

func (w Worker) execute(ctx context.Context, binary string, args, env []string, run func(stream) error) error {
	if w.Executable != "" {
		binary = w.Executable
	}
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Dir = w.Dir
	cmd.Env = w.environment(env)
	input, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	defer input.Close()
	output, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	defer output.Close()
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("agent: start worker: %w", err)
	}
	stop := context.AfterFunc(ctx, func() { input.Close(); output.Close() })
	lines := bufio.NewScanner(output)
	lines.Buffer(make([]byte, 64<<10), 4<<20)
	err = run(stream{ctx, input, lines})
	stop()
	input.Close()
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}
