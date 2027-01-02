package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestResumeDuringCollectorRename(t *testing.T) {
	home := t.TempDir()
	const plugin = "fancysauce-savings-test-market"
	markSession(t, home, plugin, "session")
	folder := filepath.Join(home, "plugins/data", plugin, "state/sessions/session")
	cursor := filepath.Join(folder, "transcript_cursor.json")
	put(t, cursor, "")
	from, to := filepath.Join(folder, "temporary"), filepath.Join(folder, "renamed")
	put(t, from, "")
	stop, done := make(chan struct{}), make(chan error, 1)
	defer func() {
		close(stop)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}()
	go func() {
		for {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			if err := os.Rename(from, to); err != nil {
				done <- err
				return
			}
			from, to = to, from
		}
	}()
	frames := strings.NewReplacer("read\n", "", "collect\n", "").Replace(claudeStart + claudeInit + claudeDone)
	a := Claude{ConfigDir: home, Worker: Worker{Resume: "session", Start: func(context.Context, Command) (Process, error) {
		f, err := os.OpenFile(cursor, os.O_WRONLY|os.O_APPEND, 0600)
		if err != nil {
			return Process{}, err
		}
		defer f.Close()
		if _, err := f.WriteString("x"); err != nil {
			return Process{}, err
		}
		return frameProcess(frames), nil
	}}}
	for range 200 {
		out, err := a.Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
		if err != nil || out.InstallID != "install" {
			t.Fatal("lost a valid cursor update during rename", err)
		}
	}
}

func TestClaudeRequestDeduplication(t *testing.T) {
	terminal(t)
	put(t, "dialogue", claudeStart+claudeInit+strings.Replace(claudeDone, `{"type":"result"`, `{"type":"assistant","session_id":"session","request_id":"req","parent_tool_use_id":null}
{"type":"result"`, 1))
	out, err := (Claude{}).Run(t.Context(), testJob(t, "install", nil), step, "hello")
	if err != nil || len(out.Requests) != 1 || out.Requests[0].RequestID != "req" || len(out.Batch.Evidence) != 2 {
		t.Fatal("duplicated assistant request", err)
	}
}
