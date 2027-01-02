package agent

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestConcurrentLauncherTimes(t *testing.T) {
	dir, _, _ := claudeFixture(t)
	job := testJob(t, "", func(string) {})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	discovered := false
	var launched time.Time
	w := Worker{Home: dir, Dir: dir, Start: func(ctx context.Context, cmd Command) (Process, error) {
		if slices.Contains(cmd.Args, "list") {
			discovered = true
			return frameProcess(`[{"id":"fancysauce-savings@test","enabled":true}]`), nil
		}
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
	if err != nil || !discovered || len(out.Batch.Events) != 2 || len(fast.Batch.Events) != 2 {
		t.Fatal("expected discovery and two independent turns", err)
	}
	start, end := out.Batch.Events[0].Observation, out.Batch.Events[1].Observation
	if start.StartedAt.Before(launched) || !end.StartedAt.Equal(start.StartedAt) || end.EndedAt.Before(start.StartedAt) ||
		fast.Batch.Events[1].Observation.EndedAt.After(start.StartedAt) {
		t.Fatal("discovery or a concurrent turn supplied the start", start, end)
	}
}

func TestProgressDuringLaunch(t *testing.T) {
	for _, name := range []string{"started", "failed"} {
		t.Run(name, func(t *testing.T) {
			job := testJob(t, "", func(string) {})
			var launched time.Time
			w := Worker{Start: func(ctx context.Context, _ Command) (Process, error) {
				fs.ReportProgress(ctx, fs.Result{InstallID: "install", SessionID: "session"})
				requests := []fs.Request{{RequestID: "early"}}
				fs.ReportProgress(ctx, fs.Result{Requests: requests})
				requests[0].RequestID = "changed"
				if name == "failed" {
					return Process{}, errors.New("start failed")
				}
				launched = time.Now()
				return frameProcess(strings.ReplaceAll(claudePlain, "read\n", "")), nil
			}}
			out, err := (Claude{Worker: w, ConfigDir: t.TempDir()}).Run(t.Context(), job, step, "hello")
			b := out.Batch
			if name == "failed" {
				if err == nil || len(b.Events) != 2 || b.Events[1].Observation.Status != "failed" || len(b.Evidence) != 0 || len(b.Events[1].Observation.Links) != 0 {
					t.Fatal("failed launcher published progress", b, err)
				}
				return
			}
			if err != nil || len(b.Events) != 3 || len(b.Evidence) != 2 || b.Evidence[0].InstallID != "install" ||
				b.Evidence[1].RequestID != "early" || b.Evidence[1].SessionID != "session" {
				t.Fatal("lost launcher progress", b, err)
			}
			start, live, end := b.Events[0].Observation, b.Events[1].Observation, b.Events[2].Observation
			if start.StartedAt.Before(launched) || !live.StartedAt.Equal(start.StartedAt) || live.Status != "running" ||
				len(live.Links) != 1 || live.Links[0].ID != "session" || !slices.Equal(live.Links, end.Links) || end.Status != "completed" {
				t.Fatal("progress did not follow the process start", b)
			}
		})
	}
}
