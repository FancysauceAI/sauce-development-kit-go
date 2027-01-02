package agent

import (
	"context"
	"strings"
	"testing"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestOneOff(t *testing.T) {
	terminal(t)
	put(t, "dialogue", claudePlain)
	starts := 0
	w := Worker{Ephemeral: true, Start: func(ctx context.Context, c Command) (Process, error) {
		starts++
		for _, kv := range c.Env {
			if strings.HasPrefix(kv, "FANCYSAUCE_FACTORY_") || strings.HasPrefix(kv, "SOUS_") {
				t.Fatal("factory environment on one-off")
			}
		}
		return startLocal(ctx, c)
	}}
	out, err := (Claude{Worker: w}).Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
	if err != nil || starts != 1 || out.SessionID != "session" || len(out.Batch.Events) != 0 {
		t.Fatal("one-off Claude", err)
	}
	w.Ephemeral = false
	put(t, "dialogue", codexPlain)
	out, err = (Codex{Worker: w}).Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
	if err != nil || starts != 2 || out.SessionID != "thread" || len(out.Batch.Events) != 0 {
		t.Fatal("one-off Codex", err)
	}
}
