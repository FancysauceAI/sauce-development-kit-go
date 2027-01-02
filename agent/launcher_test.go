package agent

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestConcurrentLauncherTimes(t *testing.T) {
	dir := t.TempDir()
	job := testJob(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var launched time.Time
	w := Worker{Home: dir, Dir: dir, Start: func(ctx context.Context, cmd Command) (Process, error) {
		frames := codexPlain
		if cmd.Program == "claude" {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return Process{}, ctx.Err()
			}
			launched = time.Now()
			frames = claudePlain
		}
		return frameProcess(strings.ReplaceAll(frames, "read\n", "")), nil
	}}
	slow := Claude{Worker: w, ConfigDir: dir, PluginDirs: []string{dir}}
	done := make(chan Result, 1)
	go func() {
		out, err := slow.Run(ctx, job, fs.Step{Name: "slow"}, "hello")
		if err != nil {
			t.Error(err)
		}
		done <- out
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("launcher did not start")
	}
	fast, err := (Codex{Worker: w, CodexHome: dir}).Run(ctx, job, fs.Step{Name: "fast"}, "hello")
	close(release)
	out := <-done
	if err != nil || len(out.Batch.Events) != 3 || len(fast.Batch.Events) != 3 {
		t.Fatal("expected two independent turns", err)
	}
	start, end := out.Batch.Events[0].Observation, out.Batch.Events[2].Observation
	if start.StartedAt.Before(launched) || !end.StartedAt.Equal(start.StartedAt) || end.EndedAt.Before(start.StartedAt) ||
		fast.Batch.Events[2].Observation.EndedAt.After(start.StartedAt) {
		t.Fatal("incorrect concurrent start", start, end)
	}
}

func TestProgressDuringLaunch(t *testing.T) {
	for _, name := range []string{"started", "failed"} {
		t.Run(name, func(t *testing.T) {
			job := testJob(t, nil)
			var launched time.Time
			w := Worker{Start: func(ctx context.Context, _ Command) (Process, error) {
				fs.ReportProgress(ctx, fs.Result{SessionID: "session"})
				if name == "failed" {
					return Process{}, errors.New("start failed")
				}
				launched = time.Now()
				// Exit before the CLI reports an ID, so only Start can supply it.
				return frameProcess(""), nil
			}}
			out, err := (Claude{Worker: w, ConfigDir: t.TempDir()}).Run(t.Context(), job, step, "hello")
			b := out.Batch
			if name == "failed" {
				if err == nil || len(b.Events) != 2 || b.Events[1].Observation.Status != "failed" || b.Events[1].Observation.SessionID != "" || len(b.Events[1].Observation.Links) != 0 {
					t.Fatal("failed launcher published progress", b, err)
				}
				return
			}
			if err == nil || len(b.Events) != 3 || b.Events[0].Observation.SessionID != "" {
				t.Fatal("lost launcher progress", b, err)
			}
			start, live, end := b.Events[0].Observation, b.Events[1].Observation, b.Events[2].Observation
			if start.StartedAt.Before(launched) || !live.StartedAt.Equal(start.StartedAt) || live.Status != "running" ||
				live.SessionID != "session" || end.SessionID != live.SessionID || end.Status != "failed" {
				t.Fatal("progress did not follow the process start", b)
			}
		})
	}
}
