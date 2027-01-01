// Package agent runs one isolated Claude Code or Codex turn with an optional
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
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

// Worker belongs to the host. Use a dedicated home, a trusted executable and
// a provider key separate from the SDK key. Timeout defaults to 30 seconds.
type Worker struct {
	Home, Dir, Model    string
	APIKey              string `json:"-"`
	BaseURL, Executable string
	Timeout             time.Duration
	// PersistSession allows the CLI to write a local transcript for usage
	// collection. The caller controls retention in the dedicated worker home.
	PersistSession bool
}

// Result keeps the provider output separate from the batch. Only Batch is
// suitable for ingestion, including when the call returns an error.
type Result struct {
	Text   string
	Native json.RawMessage
	Batch  fs.Batch
}

func (w Worker) validate() (Worker, error) {
	if w.Home == "" || w.Dir == "" || w.Model == "" || w.APIKey == "" {
		return w, errors.New("agent: home, working directory, model and provider API key are required")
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
	if w.Timeout <= 0 {
		w.Timeout = 30 * time.Second
	}
	return w, nil
}

type stream struct {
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
	ctx, cancel := context.WithTimeout(ctx, w.Timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Dir = w.Dir
	cmd.Env = append([]string{"HOME=" + w.Home, "PATH=" + os.Getenv("PATH")}, env...)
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
	err = run(stream{input, lines})
	stop()
	input.Close()
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}
