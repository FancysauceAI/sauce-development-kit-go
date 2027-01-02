//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package fancysauce_test

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
	"github.com/FancysauceAI/sauce-development-kit-go/agent"
)

type launchInput func()

func (pause launchInput) Write(b []byte) (int, error) { pause(); return len(b), nil }
func (launchInput) Close() error                      { return nil }

func TestLauncherChild(t *testing.T) {
	mode := os.Getenv("FACTORY_CHILD_MODE")
	if !strings.HasPrefix(mode, "launcher-") {
		t.Skip("child process")
	}
	dir := os.Getenv("FACTORY_TEST_DIR")
	c, f := deliveryClient(t, fs.Config{FactoryOutbox: dir, Endpoint: os.Getenv("FACTORY_TEST_URL")})
	pause := func() {
		if err := c.ForceFlush(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stdout.Write([]byte{'!'}); err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, os.Stdin)
	}
	w := agent.Worker{Home: dir, Start: func(ctx context.Context, cmd agent.Command) (agent.Process, error) {
		if strings.HasSuffix(mode, "before") {
			pause()
		}
		// Stop on the first protocol write, before the prompt can reach the worker.
		return agent.Process{Stdin: launchInput(pause), Stdout: io.NopCloser(strings.NewReader("")),
			Wait: func() error { <-ctx.Done(); return nil }, Stop: func() error { return nil }}, nil
	}}
	run := (agent.Claude{Worker: w, ConfigDir: dir}).Run
	if strings.Contains(mode, "codex") {
		run = (agent.Codex{Worker: w, CodexHome: dir}).Run
	}
	_, err := run(t.Context(), f.Job(mode), fs.Step{Name: "build"}, "prompt")
	t.Fatal("launcher escaped barrier", err)
}

func TestKilledLauncher(t *testing.T) {
	for _, cli := range []string{"claude", "codex"} {
		for _, when := range []string{"before", "after"} {
			mode := "launcher-" + cli + "-" + when
			t.Run(mode, func(t *testing.T) {
				var r stepReceiver
				cfg := r.config(t)
				child := startChild(t, cfg, mode)
				open, err := filepath.Glob(filepath.Join(cfg.FactoryOutbox, ".client-*", "open-*.json"))
				if err != nil || (when == "after" && len(open) != 1) || (when == "before" && len(open) != 0) {
					t.Errorf("open steps at launcher boundary: %d, %v", len(open), err)
				}
				child.kill(t)
				c, f := deliveryClient(t, cfg)
				if when == "before" {
					// A replacement must still be able to record the original attempt.
					runStep(t, f, mode)
				}
				if err := c.Shutdown(t.Context()); err != nil {
					t.Fatal(err)
				}
				want := "cancelled"
				if when == "before" {
					want = "completed"
				}
				r.check(t, mode, want)
				r.mu.Lock()
				defer r.mu.Unlock()
				if len(r.events) != 2 {
					t.Fatal("expected one start and one end", r.events)
				}
			})
		}
	}
}
