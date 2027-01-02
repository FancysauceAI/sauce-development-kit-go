package agent

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func markSession(t *testing.T, home, name, id string) {
	t.Helper()
	root := filepath.Join(home, "plugins", "data", name)
	put(t, filepath.Join(root, "install.json"), `{"install_id":"install"}`)
	if err := os.MkdirAll(filepath.Join(root, "state", "sessions", id), 0700); err != nil {
		t.Fatal(err)
	}
}

func TestClaudeUnverifiedSession(t *testing.T) {
	for _, tc := range []string{"hook failed", "hooks off", "two collectors"} {
		t.Run(tc, func(t *testing.T) {
			terminal(t)
			home := os.Getenv("CLAUDE_CONFIG_DIR")
			markSession(t, home, "fancysauce-savings-test-market", "earlier")
			init := strings.Replace(claudeInit, "collect\n", "", 1)
			switch tc {
			case "hooks off":
				init = "read\n" + init[strings.Index(init, `{"type":"system","subtype":"init"`):]
			case "two collectors":
				init = claudeInit
				markSession(t, home, "fancysauce-savings-nightly-test", "session")
			}
			put(t, "dialogue", claudeStart+init+claudeDone)
			out, err := (Claude{}).Run(t.Context(), testJob(t, "override", nil), step, "hello")
			if err != nil || out.Text != "done" || len(out.Batch.Evidence) != 0 || len(out.Batch.Events) != 2 || len(out.Batch.Events[1].Observation.Links) > 0 {
				t.Fatal(err, out)
			}
		})
	}
}

func TestCodexUnverifiedSession(t *testing.T) {
	for _, tc := range []string{"hooks off", "two collectors", "missing completion"} {
		t.Run(tc, func(t *testing.T) {
			terminal(t)
			home := os.Getenv("CODEX_HOME")
			markSession(t, home, "fancysauce-savings-test", "earlier")
			dialogue := codexDialogue(t, "trusted")
			switch tc {
			case "hooks off":
				dialogue = strings.Replace(dialogue, "collect\n", "", 1)
			case "two collectors":
				markSession(t, home, "fancysauce-savings-staging-test", "thread")
			case "missing completion":
				lines := strings.Split(dialogue, "\n")
				for i, line := range lines {
					if strings.Contains(line, "hook/completed") && strings.Contains(line, "sessionStart") {
						lines[i] = ""
					}
				}
				dialogue = strings.Join(lines, "\n")
				dialogue = strings.ReplaceAll(dialogue, "\n\n", "\n")
			}
			put(t, "dialogue", dialogue)
			out, err := (Codex{}).Run(t.Context(), testJob(t, "", nil), step, "hello")
			if err != nil || out.Text != "done" || len(out.Batch.Evidence) != 0 || len(out.Batch.Events) != 2 {
				t.Fatal(err, out)
			}
			if _, err := (Codex{Worker: Worker{RequireCollector: true}}).Run(t.Context(), testJob(t, "", nil), step, "hello"); err == nil {
				t.Fatal("strict accepted missing proof")
			}
		})
	}
}

func TestSessionDirectoryBoundary(t *testing.T) {
	home := t.TempDir()
	job := testJob(t, "", nil)
	markSession(t, home, "unrelated", "session")
	markSession(t, home, "fancysauce-savings-test", "other")
	if sessionInstall(job, home, "./other") != "" || sessionInstall(job, home, "session") != "" {
		t.Fatal("accepted unrelated or redirected session")
	}
	dir := filepath.Join(home, "plugins/data/fancysauce-savings-test/state/sessions")
	if err := os.Symlink(t.TempDir(), filepath.Join(dir, "session")); err == nil && sessionInstall(job, home, "session") != "" {
		t.Fatal("followed a session symlink")
	}
}
