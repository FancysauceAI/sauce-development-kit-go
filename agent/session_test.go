package agent

import (
	"encoding/json"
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
				init = strings.Replace(claudeInit, "@test.market", "@other", 1)
				markSession(t, home, "fancysauce-savings-nightly-test", "session")
			}
			put(t, "dialogue", claudeStart+init+claudeDone)
			out, err := (Claude{}).Run(t.Context(), testJob(t, "override", nil), step, "hello")
			if err != nil || out.Text != "done" || len(out.Batch.Evidence) != 0 || len(out.Batch.Events) != 2 || len(out.Batch.Events[1].Observation.Links) > 0 {
				t.Fatal(err, out)
			}
			preflight := `read
{"type":"control_response","response":{"request_id":"collector","subtype":"success","response":{"plugins":` + installedClaude + `}}}
`
			if tc == "two collectors" {
				preflight = strings.Replace(preflight, "@test.market", "@other", 1)
			}
			put(t, "dialogue", claudeStart+preflight+init+claudeDone)
			if _, err := (Claude{Worker: Worker{RequireCollector: true}}).Run(t.Context(), testJob(t, "override", nil), step, "hello"); err == nil {
				t.Fatal("strict accepted missing proof")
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
				dialogue = strings.ReplaceAll(dialogue, "@test", "@other")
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
	if (sessionProof{}).installation(job, home, "./other") != "" || (sessionProof{}).installation(job, home, "session") != "" {
		t.Fatal("accepted unrelated or redirected session")
	}
	sibling := filepath.Join(home, "plugins/data/fancysauce-savings-inline")
	if err := os.Mkdir(sibling, 0700); err != nil {
		t.Fatal(err)
	}
	put(t, filepath.Join(sibling, "install.json"), `{"install_id":"wrong"}`)
	if err := os.Symlink("../unrelated/state", filepath.Join(sibling, "state")); err == nil && (sessionProof{}).installation(job, home, "session") != "" {
		t.Fatal("followed a sibling plugin's state")
	}
	dir := filepath.Join(home, "plugins/data/fancysauce-savings-test/state/sessions")
	if err := os.Symlink(t.TempDir(), filepath.Join(dir, "session")); err == nil && (sessionProof{}).installation(job, home, "session") != "" {
		t.Fatal("followed a session symlink")
	}
}

func TestManagedCodexDiscovery(t *testing.T) {
	terminal(t)
	home := os.Getenv("CODEX_HOME")
	markSession(t, home, "fancysauce-savings-nightly-fancysauce-nightly", "thread")
	markSession(t, home, "fancysauce-savings-nightly", "old-thread")
	for _, tc := range []struct {
		wrapper, override string
		want              bool
	}{
		{"fancysauce.sh", "", true}, {"fancysauce-nightly.sh", "", true}, {"other.sh", "", false}, {"other.sh", "/etc/codex/hooks/other.sh", true},
	} {
		var hooks []hook
		var completed string
		for _, e := range []string{"SessionStart", "UserPromptSubmit", "Stop"} {
			h := hook{Source: "system", SourcePath: "/etc/codex/hooks", TrustStatus: "managed", IsManaged: true, Enabled: true, HandlerType: "command", EventName: strings.ToLower(e[:1]) + e[1:], Command: "/etc/codex/hooks/" + tc.wrapper + " " + e}
			hooks = append(hooks, h)
			completed += `{"method":"hook/completed","params":{"threadId":"thread","turnId":"turn","run":{"eventName":"` + h.EventName + `","source":"system","sourcePath":"/etc/codex/hooks","status":"completed"}}}
`
		}
		data, _ := json.Marshal(hooks)
		dialogue := strings.ReplaceAll(codexPlain, `"hooks":[]`, `"hooks":`+string(data))
		dialogue = strings.Replace(dialogue, codexDone, completed+`{"method":"rawResponse/completed","params":{"threadId":"thread","turnId":"turn","responseId":"response"}}
`+codexDone, 1)
		put(t, "dialogue", dialogue)
		out, err := (Codex{ManagedHook: tc.override}).Run(t.Context(), testJob(t, "", nil), step, "hello")
		if tc.want {
			verifyClaim(t, out, err, "install")
		} else if err != nil || len(out.Batch.Evidence) > 0 {
			t.Fatal(err, out)
		}
	}
}

func TestLinkedPluginData(t *testing.T) {
	for _, rel := range []string{"plugins", "plugins/data"} {
		t.Run(rel, func(t *testing.T) {
			home, target := t.TempDir(), t.TempDir()
			markSession(t, target, "fancysauce-savings-test", "session")
			link := filepath.Join(home, rel)
			if err := os.MkdirAll(filepath.Dir(link), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Join(target, rel), link); err != nil {
				t.Skip(err)
			}
			if got := (sessionProof{}).installation(testJob(t, "", nil), home, "session"); got != "install" {
				t.Fatalf("got installation %q", got)
			}
		})
	}
}
