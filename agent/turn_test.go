package agent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

const answerSchema = `{"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"],"additionalProperties":false}`

func TestClaudeTurnOptions(t *testing.T) {
	terminal(t)
	const final = `{"type":"result","session_id":"session","subtype":"success","is_error":false,"structured_output":{"ok":true},"result":"{\"ok\":true}","permission_denials":[{}],"modelUsage":{"model":{"outputTokens":150}},"total_cost_usd":5,"model_usage_since_last_result":{"model":{"inputTokens":8,"cacheReadInputTokens":1,"cacheCreationInputTokens":3,"outputTokens":4,"costUSD":0.25},"other":{"outputTokens":2}}}`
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
	u := out.Usage["model"]
	if u.InputTokens != 8 || u.OutputTokens != 4 || u.CacheReadTokens != 1 || u.CacheWriteTokens != 3 || u.CostUSD == nil || *u.CostUSD != 0.25 || out.Usage["other"].OutputTokens != 2 {
		t.Fatal("wrong per-turn counts")
	}
}

func TestCodexTurnOptions(t *testing.T) {
	terminal(t)
	const updates = `{"method":"thread/tokenUsage/updated","params":{"threadId":"thread","turnId":"old","tokenUsage":{"last":` + usageA + `,"total":` + usageA + `}}}
{"method":"thread/tokenUsage/updated","params":{"threadId":"thread","turnId":"turn","tokenUsage":{"last":` + usageB + `,"total":{"inputTokens":48346,"cachedInputTokens":44032,"outputTokens":392,"totalTokens":48738}}}}
`
	final := strings.Replace(codexDone, `"text":"done"`, `"phase":"final_answer","text":"{\"ok\":true}"`, 1)
	script := strings.Replace(codexPlain, codexDone, updates+updates+final, 1)
	put(t, "dialogue", strings.Replace(script, `"modelProvider":"openai"`, `"model":"actual","modelProvider":"openai"`, 1))
	a := Codex{ServiceTier: "priority", Worker: Worker{OutputSchema: json.RawMessage(answerSchema), Effort: "low", Resume: "thread", AppendSystemPrompt: "instructions"}}
	out, err := a.Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
	if err != nil || string(out.Output) != `{"ok":true}` || out.Usage["actual"] != (Usage{InputTokens: 3314, OutputTokens: 192, CacheReadTokens: 22032}) {
		t.Fatal("wrong resumed answer or usage", err, out.Usage)
	}
	inv, frames := recorded(t, ".")
	for _, want := range []string{`"method":"thread/resume"`, `"developerInstructions":"instructions"`, `"threadId":"thread"`, `"excludeTurns":true`, `"effort":"low"`, `"serviceTierForTurn":"priority"`, `"outputSchema":` + answerSchema} {
		if !strings.Contains(frames, want) {
			t.Fatal("missing RPC option", want)
		}
	}
	if strings.Contains(frames, "experimentalRawEvents") || strings.Contains(frames, "ephemeral") || strings.Contains(strings.Join(inv.Args, " "), "instructions") {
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
		{MissingOutput, `"subtype":"success","result":"plain text"`},
		{MissingOutput, `"subtype":"success","structured_output":{"ok":1}`},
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
		wantKind(t, err, MissingOutput)
		if out.Output != nil || len(out.Native) == 0 {
			t.Fatal("returned invalid JSON or lost native output")
		}
	}
	a.Resume = "thread"
	prefix, _, _ := strings.Cut(codexPlain, `{"id":3`)
	put(t, "dialogue", prefix+`{"id":3,"error":{"code":-32600,"message":"no rollout found for thread id thread"}}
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

func TestInvalidSchemaBeforeLaunch(t *testing.T) {
	for _, schema := range []string{`{"type":"unknown"}`, `{"$ref":"file:///unavailable"}`, `{`} {
		w := Worker{OutputSchema: json.RawMessage(schema), Start: func(context.Context, Command) (Process, error) { t.Fatal("unexpected launch"); return Process{}, nil }}
		if _, err := (Claude{Worker: w}).Run(t.Context(), fs.Job{}, fs.Step{}, "hello"); err == nil {
			t.Fatal("invalid schema accepted")
		}
	}
}

func TestResumeCollectorProof(t *testing.T) {
	for _, cli := range []string{"claude", "codex"} {
		t.Run(cli, func(t *testing.T) {
			terminal(t)
			home, name, id, file := os.Getenv("CLAUDE_CONFIG_DIR"), "fancysauce-savings-test-market", "session", "transcript_cursor.json"
			script := claudeStart + `read
{"type":"control_response","response":{"request_id":"collector","subtype":"success","response":{"plugins":` + installedClaude + `}}}
` + claudeInit + claudeDone
			if cli == "codex" {
				home, name, id, file = os.Getenv("CODEX_HOME"), "fancysauce-savings-test", "thread", "codex/cursor"
				script = codexDialogue(t, "trusted")
			}
			markSession(t, home, name, id)
			cursor := filepath.Join(home, "plugins/data", name, "state/sessions", id, file)
			put(t, cursor, "old")
			w := Worker{Resume: id, RequireCollector: true}
			run := (Claude{Worker: w}).Run
			if cli == "codex" {
				run = (Codex{Worker: w}).Run
			}
			put(t, "dialogue", script)
			out, err := run(t.Context(), testJob(t, "override", nil), step, "hello")
			if err == nil || out.InstallID != "" || len(out.Batch.Evidence) > 0 || len(out.Native) == 0 {
				t.Fatal("accepted stale proof or lost final frame", err)
			}
			put(t, "install-path", cursor)
			put(t, "dialogue", strings.Replace(script, "collect\n", "collect\ninstall\n", 1))
			out, err = run(t.Context(), testJob(t, "", nil), step, "hello")
			verifyClaim(t, out, err, "install")
		})
	}
}

func TestConcurrentResume(t *testing.T) {
	terminal(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan struct{}, 2)
	a := Claude{Worker: Worker{Resume: "session", Start: func(ctx context.Context, c Command) (Process, error) {
		entered <- struct{}{}
		<-ctx.Done()
		return Process{}, ctx.Err()
	}}}
	done := make(chan error, 1)
	go func() { _, err := a.Run(ctx, fs.Job{}, fs.Step{}, "hello"); done <- err }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("missing first start")
	}
	second, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if _, err := a.Run(second, fs.Job{}, fs.Step{}, "hello"); err == nil || len(entered) != 0 {
		t.Fatal("overlapping resume admitted")
	}
	cancel()
	if !errors.Is(<-done, context.Canceled) {
		t.Fatal("lost startup cancellation")
	}
	a.Start = nil
	put(t, "dialogue", claudePlain)
	if _, err := a.Run(t.Context(), fs.Job{}, fs.Step{}, "hello"); err != nil {
		t.Fatal("session still locked", err)
	}
}

func TestCodexModelUsageWithoutRawEvents(t *testing.T) {
	terminal(t)
	const usage = `{"method":"thread/tokenUsage/updated","params":{"threadId":"thread","turnId":"turn","tokenUsage":{"last":` + usageA + `,"total":` + usageA + `}}}
{"method":"model/rerouted","params":{"threadId":"thread","turnId":"turn","fromModel":"first","toModel":"second"}}
{"method":"thread/tokenUsage/updated","params":{"threadId":"thread","turnId":"turn","tokenUsage":{"last":{"inputTokens":30,"outputTokens":0,"cacheWriteInputTokens":7,"cachedInputTokens":9,"totalTokens":30},"total":{"inputTokens":23030,"outputTokens":200,"cachedInputTokens":22009,"cacheWriteInputTokens":7,"totalTokens":23230}}}}
`
	script := strings.Replace(codexPlain, codexDone, usage+codexDone, 1)
	put(t, "dialogue", strings.Replace(script, `"modelProvider":"openai"`, `"model":"first","modelProvider":"openai"`, 1))
	out, err := (Codex{DisableRawEvents: true}).Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
	if err != nil || out.Usage["first"] != (Usage{InputTokens: 1000, CacheReadTokens: 22000, OutputTokens: 200}) || out.Usage["second"] != (Usage{InputTokens: 14, CacheReadTokens: 9, CacheWriteTokens: 7}) {
		t.Fatal("wrong model usage", err, out.Usage)
	}
}
