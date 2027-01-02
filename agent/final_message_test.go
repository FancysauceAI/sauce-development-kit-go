package agent

import (
	"strings"
	"testing"
)

func TestCodexFinalMessage(t *testing.T) {
	terminal(t)
	const streamed = `{"method":"item/completed","params":{"threadId":"thread","turnId":"turn","item":{"type":"agentMessage","phase":"commentary","text":"working"}}}
{"method":"item/completed","params":{"threadId":"thread","turnId":"turn","item":{"type":"agentMessage","phase":"final_answer","text":"done"}}}
`
	for _, final := range []string{
		`{"id":"turn","status":"completed","items":[]}`,
		`{"id":"turn","status":"completed","items":[{"type":"agentMessage","text":"first"},{"type":"agentMessage","text":"done"}]}`,
	} {
		prefix := ""
		if strings.Contains(final, `"items":[]`) {
			prefix = streamed
		}
		put(t, "dialogue", strings.Replace(codexPlain, codexDone, prefix+`{"method":"turn/completed","params":{"threadId":"thread","turn":`+final+"}}\n", 1))
		out, err := (Codex{}).Run(t.Context(), testJob(t, "", nil), step, "hello")
		if err != nil || out.Text != "done" || string(out.Native) != final {
			t.Errorf("got %q, error %v", out.Text, err)
		}
	}
}
