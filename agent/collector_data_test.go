package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const secondCollector = "fancysauce-savings-local"

func TestCollectorPluginSelection(t *testing.T) {
	testCollectorFolders(t, Worker{}, true)
}

func testCollectorFolders(t *testing.T, base Worker, plugin bool) {
	for _, cli := range []string{"claude", "codex"} {
		t.Run(cli, func(t *testing.T) {
			home := t.TempDir()
			id, folder := "session", "fancysauce-savings-test-market"
			script := claudeStart + claudeInit + claudeDone
			if cli == "codex" {
				id, folder = "thread", "fancysauce-savings-test"
				script = codexDialogue(t, "trusted")
			}
			for _, name := range []string{folder, secondCollector} {
				markSession(t, home, name, id)
			}
			put(t, filepath.Join(home, "plugins/data", secondCollector, "install.json"), `{"install_id":"local"}`)
			selected, other, want := folder, secondCollector, "install"
			if !plugin {
				selected, other, want = other, selected, "local"
			}
			frames := strings.NewReplacer("read\n", "", "collect\n", "").Replace(script)
			for _, mode := range []string{"fresh", "resume", "stale"} {
				t.Run(mode, func(t *testing.T) {
					w := base
					if mode != "fresh" {
						w.Resume = id
					}
					w.Start = func(context.Context, Command) (Process, error) {
						name := selected
						if mode == "stale" {
							name = other
						}
						put(t, filepath.Join(home, "plugins/data", name, "state/sessions", id, mode), "changed")
						return frameProcess(frames), nil
					}
					run := (Claude{Worker: w, ConfigDir: home}).Run
					if cli == "codex" {
						run = (Codex{Worker: w, CodexHome: home}).Run
					}
					out, err := run(t.Context(), testJob(t, "", nil), step, "hello")
					if mode == "stale" {
						if err != nil || len(out.Batch.Evidence) != 0 || out.InstallID != "" {
							t.Fatal("accepted another collector's update", err)
						}
						return
					}
					verifyClaim(t, out, err, want)
				})
			}
		})
	}
}

func TestAmbiguousCollectorWarning(t *testing.T) {
	home := t.TempDir()
	const other = "fancysauce-savings-another"
	markSession(t, home, secondCollector, "thread")
	markSession(t, home, other, "thread")
	frames := strings.NewReplacer("read\n", "", "collect\n", "").Replace(codexDialogue(t, "trusted"))
	var warnings []string
	job := testJob(t, "", func(s string) { warnings = append(warnings, s) })
	a := Codex{CodexHome: home, Worker: Worker{Start: func(context.Context, Command) (Process, error) { return frameProcess(frames), nil }}}
	for i := range 2 {
		out, err := a.Run(t.Context(), job, attempt(i+1), "hello")
		if err != nil || len(out.Batch.Evidence) != 0 {
			t.Fatal("ambiguous proof accepted", err)
		}
		a.Resume = "thread"
	}
	if len(warnings) != 1 || !strings.Contains(warnings[0], secondCollector) || !strings.Contains(warnings[0], other) {
		t.Fatal("missing collector names", warnings)
	}
}

func TestCollectorData(t *testing.T) {
	testCollectorFolders(t, Worker{CollectorData: secondCollector}, false)
	for _, name := range []string{"..", "/tmp/fancysauce-savings", "other", "fancysauce-savings-a/b", "fancysauce-savings-a\\b"} {
		if _, err := (Worker{CollectorData: name}).validate(); err == nil {
			t.Errorf("accepted collector folder %q", name)
		}
	}
}

func TestCollectorDataLateResume(t *testing.T) {
	terminal(t)
	home := os.Getenv("CODEX_HOME")
	markSession(t, home, "fancysauce-savings-test", "thread")
	markSession(t, home, secondCollector, "thread")
	path := filepath.Join(home, "plugins/data", secondCollector, "state/sessions/thread/cursor")
	put(t, path, "old")
	put(t, "install-path", path)
	put(t, "dialogue", strings.Replace(codexDialogue(t, "trusted"), codexDone, "install\n"+codexDone, 1))
	a := Codex{Worker: Worker{CollectorData: secondCollector, Resume: "thread", RequireCollector: true}}
	out, err := a.Run(t.Context(), testJob(t, "", nil), step, "hello")
	verifyClaim(t, out, err, "install")
}
