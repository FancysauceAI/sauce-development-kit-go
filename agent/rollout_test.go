package agent

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

type closingRecorder struct {
	recorder
	closed chan struct{}
}

func (r *closingRecorder) Close() error { close(r.closed); return nil }

func TestResumeRolloutEvidence(t *testing.T) {
	const record = `{"type":"token_usage_record","payload":{"thread_id":"thread","turn_id":"turn","response_id":"resp_current","usage":{"input_tokens":17271,"cached_input_tokens":16512,"cache_write_input_tokens":0,"output_tokens":6,"reasoning_output_tokens":0,"total_tokens":17277},"thread_token_usage":{"input_tokens":33810,"cached_input_tokens":16512,"output_tokens":22,"total_tokens":33832}}}
`
	const update = `{"method":"thread/tokenUsage/updated","params":{"threadId":"thread","turnId":"turn","tokenUsage":{"last":{"inputTokens":17271,"cachedInputTokens":16512,"outputTokens":6,"totalTokens":17277},"total":{"inputTokens":33810,"cachedInputTokens":16512,"outputTokens":22,"totalTokens":33832}}}}
`
	for _, mode := range []string{"path", "fallback", "wrong total", "wrong last", "wrong cumulative", "malformed counts", "no records", "outside", "symlink", "oversize"} {
		t.Run(mode, func(t *testing.T) {
			home := t.TempDir()
			const name = "fancysauce-savings-test"
			markSession(t, home, name, "thread")
			dir := filepath.Join(home, "sessions", "2026", "01", "01")
			if mode == "outside" {
				dir = t.TempDir()
			}
			path := filepath.Join(dir, "rollout-example-thread.jsonl")
			put(t, path, strings.Replace(record, "resp_current", "resp_old", 1))
			reported := path
			if mode == "symlink" {
				reported = filepath.Join(home, "rollout-link-thread.jsonl")
				if err := os.Symlink(path, reported); err != nil {
					t.Skip(err)
				}
			}
			prefix, _, _ := strings.Cut(codexDialogue(t, "trusted"), `{"method":"rawResponse/completed"`)
			if mode != "fallback" {
				raw, _ := json.Marshal(reported)
				prefix = strings.Replace(prefix, `"thread":{"id":"thread"}`, `"thread":{"id":"thread","path":`+string(raw)+`}`, 1)
			}
			frames := strings.NewReplacer("read\n", "", "collect\n", "").Replace(prefix + update + codexDone)
			data := record
			switch mode {
			case "wrong cumulative":
				data = strings.Replace(data, "33810", "33809", 1)
			case "malformed counts":
				data = strings.Replace(data, "17271", `"bad"`, 1)
			case "wrong total":
				data = strings.Replace(data, "33832", "33833", 1)
			case "wrong last":
				data = strings.Replace(data, "16512", "16511", 1)
			case "no records":
				data = ""
			case "oversize":
				data = strings.Repeat(" ", (8<<20)+1) + "\n" + data
			}
			data = strings.Replace(record, `"thread_id":"thread"`, `"thread_id":"other"`, 1) + strings.Replace(record, `"turn_id":"turn"`, `"turn_id":"old"`, 1) + data
			w := Worker{Resume: "thread", RequireCollector: true, Start: func(context.Context, Command) (Process, error) {
				put(t, filepath.Join(home, "plugins/data", name, "state/sessions/thread/codex/update"), "changed")
				input := &closingRecorder{closed: make(chan struct{})}
				p := frameProcess(frames)
				p.Stdin = input
				p.Wait = func() error {
					<-input.closed
					f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
					if err != nil {
						return err
					}
					defer f.Close()
					_, err = f.WriteString(data)
					return err
				}
				return p, nil
			}}
			out, err := (Codex{Worker: w, CodexHome: home}).Run(t.Context(), testJob(t, "", nil), step, "hello")
			if err != nil || out.Text != "done" {
				t.Fatal("rollout changed turn outcome", err)
			}
			switch mode {
			case "no records", "outside", "symlink", "oversize":
				if len(out.Requests) != 0 || len(out.Batch.Evidence) != 1 {
					t.Fatal("claimed unverifiable request")
				}
			default:
				want := fs.Request{TurnID: "turn", ResponseID: "resp_current"}
				if mode == "path" || mode == "fallback" {
					want.EventUUID = "38b700eb-c1bd-702c-1377-385c4718c906"
				}
				if len(out.Requests) != 1 || out.Requests[0] != want || len(out.Batch.Evidence) != 2 || out.Batch.Evidence[1].Request != want {
					t.Fatal("missing or incorrect resumed request")
				}
			}
		})
	}
}
