package agent

import (
	"context"
	"encoding/json"
	"reflect"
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
					frames := codexPlain
					if tc.policy == "workspaceWrite" {
						frames = workspaceFrames(`{"network_access":false,"writable_roots":[],"exclude_tmpdir_env_var":false,"exclude_slash_tmp":false}`)
					}
					p := frameProcess(strings.ReplaceAll(frames, "read\n", ""))
					p.Stdin = &input
					return p, nil
				}}
				if method == "thread/resume" {
					w.Resume = "thread"
				}
				a := Codex{Worker: w, CodexHome: t.TempDir(), Sandbox: tc.sandbox, AvoidProjectTrust: tc.avoid}
				if tc.sandbox != "" {
					a.Config = map[string]string{"sandbox_mode": `"workspace-write"`}
				}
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

func workspaceFrames(workspace string) string {
	return strings.Replace(codexMCP, `"config":{`, `"config":{"sandbox_workspace_write":`+workspace+`,`, 1)
}

func TestCodexWorkspacePermissions(t *testing.T) {
	root := t.TempDir()
	roots, _ := json.Marshal([]string{root})
	valid := `{"network_access":true,"writable_roots":` + string(roots) + `,"exclude_tmpdir_env_var":true,"exclude_slash_tmp":false}`
	for _, tc := range []struct{ name, config string }{
		{"effective", valid},
		{"missing", "null"},
		{"incomplete", strings.Replace(valid, `"exclude_slash_tmp":false`, `"other":false`, 1)},
		{"invalid", strings.Replace(valid, string(roots), `["relative"]`, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var input recorder
			a := Codex{CodexHome: t.TempDir(), Sandbox: "workspace-write", AvoidProjectTrust: true}
			a.MCPServers = map[string]map[string]any{}
			a.Start = func(context.Context, Command) (Process, error) {
				p := frameProcess(strings.ReplaceAll(workspaceFrames(tc.config), "read\n", ""))
				p.Stdin = &input
				return p, nil
			}
			_, err := a.Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
			if tc.config != valid {
				if err == nil || strings.Contains(input.String(), "turn/start") {
					t.Fatal("sent prompt or accepted unreadable workspace policy", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := map[string]any{"type": "workspaceWrite", "networkAccess": true, "writableRoots": []any{root}, "excludeTmpdirEnvVar": true, "excludeSlashTmp": false}
			for input.Len() > 0 {
				var msg struct {
					Method string
					Params struct{ SandboxPolicy map[string]any }
				}
				line, _ := input.ReadBytes('\n')
				if err := json.Unmarshal(line, &msg); err != nil {
					t.Fatal(err)
				}
				if msg.Method == "turn/start" {
					if !reflect.DeepEqual(msg.Params.SandboxPolicy, want) {
						t.Fatal("wrong permissions", msg.Params.SandboxPolicy)
					}
					return
				}
			}
			t.Fatal("missing turn")
		})
	}
}

func TestCodexProjectTrustConfigMode(t *testing.T) {
	a := Codex{CodexHome: t.TempDir(), AvoidProjectTrust: true, Config: map[string]string{"sandbox_mode": `"workspace-write"`}}
	a.Start = func(context.Context, Command) (Process, error) {
		return frameProcess(strings.ReplaceAll(codexPlain, "read\n", "")), nil
	}
	if _, err := a.Run(t.Context(), fs.Job{}, fs.Step{}, "hello"); err == nil || !strings.Contains(err.Error(), "sandbox_mode") {
		t.Fatal("expected explicit sandbox_mode error", err)
	}
}
