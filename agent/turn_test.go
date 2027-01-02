package agent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

const answerSchema = `{"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"],"additionalProperties":false}`

func TestClaudeTurnOptions(t *testing.T) {
	terminal(t)
	const final = `{"type":"result","session_id":"session","subtype":"success","is_error":false,"structured_output":{"ok":true},"result":"{\"ok\":true}","permission_denials":[{}]}`
	put(t, "dialogue", strings.Replace(claudePlain, claudeDone, `{"type":"rate_limit_event"}
{"type":"system","subtype":"permission_denied"}
`+final+"\n", 1))
	var path string
	w := Worker{OutputSchema: json.RawMessage(answerSchema), Effort: "low", AppendSystemPrompt: "private instructions", Resume: "session"}
	w.Start = func(ctx context.Context, c Command) (Process, error) {
		i := slices.Index(c.Args, "--append-system-prompt-file")
		if i < 0 || strings.Contains(strings.Join(c.Args, " "), w.AppendSystemPrompt) {
			t.Fatal("system prompt exposed or absent")
		}
		path = c.Args[i+1]
		data, err := os.ReadFile(path)
		if err != nil || string(data) != w.AppendSystemPrompt {
			t.Fatal("missing prompt file")
		}
		return startLocal(ctx, c)
	}
	a := Claude{Worker: w, Tools: []string{"Read", "Bash"}, AllowedTools: []string{"Read"}, DisallowedTools: []string{"Bash"}, PermissionMode: "dontAsk"}
	out, err := a.Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
	if err != nil || string(out.Native) != final || string(out.Output) != `{"ok":true}` || out.Text != string(out.Output) {
		t.Fatal("missing answer", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("left prompt file behind")
	}
	inv, _ := recorded(t, ".")
	for _, pair := range []string{"--effort|low", "--json-schema|" + answerSchema, "--resume|session", "--tools|Read,Bash", "--allowedTools|Read", "--disallowedTools|Bash", "--permission-mode|dontAsk"} {
		if !strings.Contains(strings.Join(inv.Args, "|"), pair) {
			t.Fatal("missing option", pair)
		}
	}
}

func TestCodexTurnOptions(t *testing.T) {
	terminal(t)
	final := strings.Replace(codexDone, `"text":"done"`, `"phase":"final_answer","text":"{\"ok\":true}"`, 1)
	put(t, "dialogue", strings.Replace(codexPlain, codexDone, final, 1))
	a := Codex{ServiceTier: "priority", Worker: Worker{OutputSchema: json.RawMessage(answerSchema), Effort: "low", Resume: "thread", AppendSystemPrompt: "instructions"}}
	out, err := a.Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
	if err != nil || string(out.Output) != `{"ok":true}` {
		t.Fatal("wrong resumed answer", err)
	}
	inv, frames := recorded(t, ".")
	for _, want := range []string{`"method":"thread/resume"`, `"developerInstructions":"instructions"`, `"threadId":"thread"`, `"excludeTurns":true`, `"effort":"low"`, `"serviceTierForTurn":"priority"`, `"outputSchema":` + answerSchema} {
		if !strings.Contains(frames, want) {
			t.Fatal("missing RPC option", want)
		}
	}
	if strings.Contains(frames, "ephemeral") || strings.Contains(strings.Join(inv.Args, " "), "instructions") {
		t.Fatal("start-only flag on resume or exposed prompt")
	}
}

func wantKind(t *testing.T, err error, kind ErrorKind) *TurnError {
	t.Helper()
	var e *TurnError
	if !errors.As(err, &e) || e.Kind != kind {
		t.Fatalf("want %s, got %v", kind, err)
	}
	return e
}

func TestClaudeTurnErrors(t *testing.T) {
	terminal(t)
	for _, tc := range []struct {
		kind  ErrorKind
		frame string
	}{
		{ModelUnavailable, `"subtype":"success","is_error":true,"api_error_type":"not_found_error","api_error_status":404,"result":"unknown model"`},
		{MaxTurns, `"subtype":"error_max_turns","is_error":true,"errors":["turn limit"]`},
		{RateLimit, `"subtype":"success","is_error":true,"api_error_status":429,"api_error_type":"rate_limit_error","result":"limit"`},
		{Authentication, `"subtype":"success","is_error":true,"api_error_status":null,"api_error":"no_credential","result":"no login"`},
		{Authentication, `"subtype":"success","is_error":true,"api_error_status":401,"result":"unauthorized"`},
		{Refused, `"subtype":"success","is_error":false,"stop_reason":"refusal","result":"refused"`},
		{MissingOutput, `"subtype":"error_max_structured_output_retries","errors":["missing answer"]`},
		{MissingOutput, `"subtype":"success","is_error":false,"result":"not JSON"`},
		{Other, `"subtype":"error_during_execution","is_error":true,"errors":["failed"]`},
		{SessionNotFound, `"subtype":"error_during_execution","is_error":true,"startup_failure_reason":"resume_target_not_found","errors":["No conversation found with session ID: session"]`},
	} {
		final := `{"type":"result","session_id":"session",` + tc.frame + "}"
		w := Worker{OutputSchema: json.RawMessage(answerSchema)}
		script := strings.Replace(claudePlain, claudeDone, final+"\n", 1)
		if tc.kind == SessionNotFound {
			w.Resume = "session"
			script = "read\n" + final + "\n"
		}
		put(t, "dialogue", script)
		out, err := (Claude{Worker: w}).Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
		e := wantKind(t, err, tc.kind)
		if string(out.Native) != final || e.Message == "" || out.Output != nil {
			t.Fatal("lost final error", tc.kind)
		}
	}
}

func TestCodexTurnErrors(t *testing.T) {
	terminal(t)
	a := Codex{Worker: Worker{OutputSchema: json.RawMessage(answerSchema)}}
	for _, tc := range []struct {
		code string
		kind ErrorKind
	}{
		{"modelNotFound", ModelUnavailable}, {"unauthorized", Authentication}, {"misalignmentPolicyViolation", Refused}, {"rateLimitExceeded", RateLimit}, {"other", Other},
	} {
		final := `{"id":"turn","status":"failed","error":{"message":"failed","codexErrorInfo":"` + tc.code + `"}}`
		script := `{"method":"account/rateLimits/updated","params":{"rateLimits":{"primary":{"usedPercent":100,"resetsAt":2000000000}}}}
{"method":"turn/completed","params":{"threadId":"thread","turn":` + final + "}}\n"
		put(t, "dialogue", strings.Replace(codexPlain, codexDone, script, 1))
		out, err := a.Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
		e := wantKind(t, err, tc.kind)
		if e.Message != "failed" || string(out.Native) != final || (tc.kind == RateLimit && e.RetryAt.Unix() != 2000000000) || (tc.kind != RateLimit && !e.RetryAt.IsZero()) {
			t.Fatal("wrong error detail", e)
		}
	}
	for _, text := range []string{"", "not JSON", `{}`} {
		put(t, "dialogue", strings.Replace(codexPlain, `"text":"done"`, `"text":"`+text+`"`, 1))
		out, err := a.Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
		want := ""
		if text == "{}" {
			want = text
		}
		if err != nil || string(out.Output) != want || out.Text != text || len(out.Native) == 0 {
			t.Fatal("returned invalid JSON or lost native output")
		}
	}
	a.Resume = "thread"
	prefix, _, _ := strings.Cut(codexPlain, `{"id":2`)
	put(t, "dialogue", prefix+`{"id":2,"error":{"code":-32600,"message":"no rollout found for thread id thread"}}
`)
	out, err := a.Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
	wantKind(t, err, SessionNotFound)
	if !json.Valid(out.Native) {
		t.Fatal("lost RPC failure")
	}
	put(t, "dialogue", "read\n")
	_, err = a.Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
	wantKind(t, err, ProcessExit)
}

func TestClaudePassesThroughStructuredJSON(t *testing.T) {
	terminal(t)
	for _, answer := range []string{`"structured_output":{"ok":1}`, `"result":"{\"ok\":1}"`} {
		put(t, "dialogue", strings.Replace(claudePlain, `"result":"done"`, answer, 1))
		out, err := (Claude{Worker: Worker{OutputSchema: json.RawMessage(answerSchema)}}).Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
		if err != nil || string(out.Output) != `{"ok":1}` {
			t.Fatal("lost structured answer", err)
		}
	}
}
