package agent

import (
	"context"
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
