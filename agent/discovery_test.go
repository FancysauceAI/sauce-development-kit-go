package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestConcurrentAgents(t *testing.T) {
	terminal(t)
	job := testJob(t, nil)
	var wg sync.WaitGroup
	for i := range 4 {
		dir := t.TempDir()
		w := Worker{Dir: dir}
		run, script, want := Claude{Worker: w}.Run, claudePlain, "session"
		if i%2 == 1 {
			run, script, want = Codex{Worker: w}.Run, codexPlain, "thread"
		}
		put(t, filepath.Join(dir, "dialogue"), script)
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, err := run(t.Context(), job, fs.Step{Name: "work", Attempt: i + 1}, "hello")
			if err != nil || len(out.Batch.Events) != 3 || out.Batch.Events[2].Observation.SessionID != want || out.Batch.Events[2].Observation.Attempt != i+1 {
				t.Errorf("mixed up concurrent workers: %v %v", err, out.Batch)
			}
		}()
	}
	wg.Wait()
}

func TestTerminalExitAndTimeout(t *testing.T) {
	terminal(t)
	job := testJob(t, nil)
	put(t, "dialogue", "read\n")
	if _, err := (Claude{}).Run(t.Context(), job, step, "hello"); err == nil {
		t.Fatal("accepted early exit")
	}
	put(t, "dialogue", "wait\n")
	if _, err := (Codex{Worker: Worker{Timeout: 50 * time.Millisecond}}).Run(t.Context(), job, attempt(2), "hello"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestDefaultConfigFolders(t *testing.T) {
	terminal(t)
	t.Setenv("CLAUDE_CONFIG_DIR", "")
	t.Setenv("CODEX_HOME", "")
	home := os.Getenv("HOME")
	job := testJob(t, nil)
	put(t, "dialogue", claudePlain)
	if _, err := (Claude{}).Run(t.Context(), job, step, "hello"); err != nil {
		t.Fatal(err)
	}
	inv, _ := recorded(t, ".")
	if _, ok := inv.Env["CLAUDE_CONFIG_DIR"]; ok || inv.Env["HOME"] != home {
		t.Fatal("overrode default Claude configuration")
	}
	put(t, "dialogue", codexPlain)
	if _, err := (Codex{}).Run(t.Context(), job, attempt(2), "hello"); err != nil {
		t.Fatal(err)
	}
	inv, _ = recorded(t, ".")
	if inv.Env["CODEX_HOME"] != filepath.Join(home, ".codex") {
		t.Fatal("wrong default Codex home")
	}
}

func TestDefaultTimeout(t *testing.T) {
	w, err := (Worker{}).validate()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := w.runContext(context.Background())
	defer cancel()
	if _, ok := ctx.Deadline(); ok {
		t.Fatal("unexpected default deadline")
	}
	parent, stop := context.WithTimeout(t.Context(), time.Hour)
	defer stop()
	ctx, cancel = w.runContext(parent)
	defer cancel()
	if got, _ := ctx.Deadline(); time.Until(got) < 59*time.Minute {
		t.Fatal("worker shortened caller deadline")
	}
}
