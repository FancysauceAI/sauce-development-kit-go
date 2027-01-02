//go:build unix

package agent

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"
)

func TestSandboxLauncher(t *testing.T) {
	for _, mode := range []string{"success", "start failure", "cancel during start", "cancel during stop", "timeout", "early exit"} {
		t.Run(mode, func(t *testing.T) {
			terminal(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			put(t, "dialogue", claudePlain)
			dir, _ := os.Getwd()
			started := errors.New("sandbox refused")
			w := Worker{Timeout: 3 * time.Second}
			if mode == "timeout" {
				w.Timeout = 120 * time.Millisecond
				put(t, "dialogue", "wait\n")
			}
			stopped := 0
			w.Start = func(ctx context.Context, c Command) (Process, error) {
				if c.Program != "claude" || c.Dir != dir || !slices.Equal(c.Args, claudeArgs) || !slices.Contains(c.Env, "SOUS_LAUNCH_ID=launch") || !slices.Contains(c.Env, "CLAUDE_CONFIG_DIR="+os.Getenv("CLAUDE_CONFIG_DIR")) {
					t.Fatal("incomplete command")
				}
				if mode == "start failure" {
					return Process{}, started
				}
				wrapper := `umask 077; exec "$@"`
				if mode == "early exit" {
					wrapper = `/bin/sleep 10 & exit 7`
				}
				c.Args = append([]string{"-c", wrapper, "sandbox", c.Program}, c.Args...)
				c.Program = "/bin/sh"
				p, err := startLocal(ctx, c)
				if err != nil {
					return p, err
				}
				if mode == "cancel during start" {
					cancel()
				}
				stop := p.Stop
				p.Stop = func() error {
					stopped++
					if mode == "cancel during stop" {
						cancel()
					}
					return stop()
				}
				return p, nil
			}
			out, err := (Claude{Worker: w}).Run(ctx, testJob(t, nil), step, "hello")
			status := "cancelled"
			switch mode {
			case "success", "cancel during stop":
				status = "completed"
				if err != nil || out.Text != "done" {
					t.Fatal("lost turn", err)
				}
			case "start failure":
				status = "failed"
				if !errors.Is(err, started) {
					t.Fatal(err)
				}
			case "early exit":
				status = "failed"
				if err == nil || errors.Is(err, context.DeadlineExceeded) {
					t.Fatal("exit masked by timeout", err)
				}
			case "timeout":
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
			default:
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			}
			count := 2
			if status == "completed" {
				count = 3
			}
			if len(out.Batch.Events) != count || out.Batch.Events[count-1].Observation.Status != status || (mode == "start failure" && stopped != 0) || (mode != "start failure" && stopped != 1) {
				t.Fatal("unexpected lifecycle", stopped, err)
			}
		})
	}
}
