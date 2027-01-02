package agent

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestCodexProjectTrust(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		avoid                   bool
		sandbox, thread, policy string
	}{
		{"default", false, "danger-full-access", "danger-full-access", ""},
		{"full", true, "danger-full-access", "read-only", "dangerFullAccess"},
		{"workspace", true, "workspace-write", "read-only", "workspaceWrite"},
		{"empty", true, "", "read-only", ""},
	} {
		for _, method := range []string{"thread/start", "thread/resume"} {
			t.Run(tc.name+"/"+method, func(t *testing.T) {
				var input recorder
				w := Worker{Start: func(_ context.Context, c Command) (Process, error) {
					if strings.Contains(strings.Join(c.Args, " "), "sandbox_mode") {
						t.Fatal("leaked conflicting sandbox override")
					}
					p := frameProcess(strings.ReplaceAll(codexPlain, "read\n", ""))
					p.Stdin = &input
					return p, nil
				}}
				if method == "thread/resume" {
					w.Resume = "thread"
				}
				a := Codex{Worker: w, CodexHome: t.TempDir(), Sandbox: tc.sandbox, AvoidProjectTrust: tc.avoid, Config: map[string]string{"sandbox_mode": `"workspace-write"`}}
				if _, err := a.Run(t.Context(), fs.Job{}, fs.Step{}, "hello"); err != nil {
					t.Fatal(err)
				}
				var seen []string
				for input.Len() > 0 {
					line, err := input.ReadBytes('\n')
					var msg struct {
						Method string
						Params struct {
							Sandbox       string
							SandboxPolicy *struct{ Type string }
						}
					}
					if err != nil || json.Unmarshal(line, &msg) != nil {
						t.Fatal("invalid request")
					}
					switch msg.Method {
					case method:
						if msg.Params.Sandbox != tc.thread {
							t.Fatal("thread sandbox", msg.Params.Sandbox)
						}
					case "turn/start":
						p := msg.Params.SandboxPolicy
						if (tc.policy == "") != (p == nil) || p != nil && p.Type != tc.policy {
							t.Fatal("unexpected turn policy", p)
						}
					default:
						continue
					}
					seen = append(seen, msg.Method)
				}
				if len(seen) != 2 || seen[0] != method || seen[1] != "turn/start" {
					t.Fatal("missing thread or turn", seen)
				}
			})
		}
	}
}
