package agent

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func frameProcess(frames string) Process {
	return Process{Stdin: &recorder{}, Stdout: io.NopCloser(strings.NewReader(frames)),
		Wait: func() error { return nil }, Stop: func() error { return nil }}
}

func TestFailedStopReleasesResume(t *testing.T) {
	blocked := make(chan struct{})
	defer close(blocked)
	stopErr := errors.New("sandbox stop failed")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	home := t.TempDir()
	a := Claude{ConfigDir: home, Worker: Worker{Resume: "session", Start: func(context.Context, Command) (Process, error) {
		p := frameProcess("")
		p.Wait = func() error { <-blocked; return nil }
		p.Stop = func() error { return stopErr }
		cancel()
		return p, nil
	}}}
	result := make(chan error, 1)
	go func() { _, err := a.Run(ctx, fs.Job{}, fs.Step{}, "hello"); result <- err }()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || !errors.Is(err, stopErr) || !strings.Contains(err.Error(), "still be running") {
			t.Fatal("missing cancellation or cleanup failure", err)
		}
	case <-time.After(12 * time.Second):
		t.Fatal("stuck waiting for failed stop")
	}
	a.Start = func(context.Context, Command) (Process, error) {
		return frameProcess(strings.ReplaceAll(claudePlain, "read\n", "")), nil
	}
	for range 2 {
		out, err := a.Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
		if err != nil || out.Text != "done" {
			t.Fatal("resume remained locked", err)
		}
	}
}

func TestCancelDuringProviderFailureCleanup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	const limit = `{"method":"account/rateLimits/updated","params":{"rateLimits":{"primary":{"usedPercent":100,"resetsAt":2000000000}}}}
{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"turn","status":"failed","error":{"message":"limit","codexErrorInfo":"rateLimitExceeded"}}}}
`
	a := Codex{CodexHome: t.TempDir(), Worker: Worker{Start: func(context.Context, Command) (Process, error) {
		p := frameProcess(strings.ReplaceAll(strings.Replace(codexPlain, codexDone, limit, 1), "read\n", ""))
		p.Stop = func() error { cancel(); return nil }
		return p, nil
	}}}
	out, err := a.Run(ctx, testJob(t, "", nil), step, "hello")
	e := wantKind(t, err, RateLimit)
	if e.RetryAt.Unix() != 2000000000 || out.Batch.Events[1].Observation.Status != "failed" {
		t.Fatal("lost provider error or failed status")
	}
}

func TestFinalFrameAfterBrokenInput(t *testing.T) {
	const frame = `{"type":"result","is_error":true,"subtype":"error_during_execution","startup_failure_reason":"resume_target_not_found","errors":["No conversation found with session ID: session"]}`
	a := Claude{ConfigDir: t.TempDir(), Worker: Worker{Resume: "session", Start: func(context.Context, Command) (Process, error) {
		r, w := io.Pipe()
		r.Close()
		p := frameProcess(frame + "\n")
		p.Stdin = w
		return p, nil
	}}}
	out, err := a.Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
	wantKind(t, err, SessionNotFound)
	if string(out.Native) != frame {
		t.Fatal("lost final result")
	}
}

func TestDelayedStdoutAfterWait(t *testing.T) {
	a := Claude{Worker: Worker{Start: func(context.Context, Command) (Process, error) {
		r, w := io.Pipe()
		p := frameProcess("")
		p.Stdout = r
		p.Wait = func() error {
			go func() {
				defer w.Close()
				time.Sleep(400 * time.Millisecond)
				_, _ = io.WriteString(w, strings.ReplaceAll(claudePlain, "read\n", ""))
			}()
			return nil
		}
		return p, nil
	}}}
	out, err := a.Run(t.Context(), fs.Job{}, fs.Step{}, "hello")
	if err != nil || out.Text != "done" {
		t.Fatal("lost relayed result", err)
	}
}

func TestCleanupPreservesSuccessfulTurn(t *testing.T) {
	for _, provider := range []string{"claude", "codex"} {
		t.Run(provider, func(t *testing.T) {
			stopErr := errors.New("sandbox cleanup failed")
			var stopped time.Time
			w := Worker{Start: func(context.Context, Command) (Process, error) {
				frames := claudePlain
				if provider == "codex" {
					frames = codexPlain
				}
				p := frameProcess(strings.ReplaceAll(frames, "read\n", ""))
				p.Stop = func() error {
					if provider == "claude" {
						time.Sleep(1200 * time.Millisecond)
					}
					stopped = time.Now()
					return stopErr
				}
				return p, nil
			}}
			job := testJob(t, "", nil)
			var out Result
			var err error
			if provider == "claude" {
				out, err = (Claude{Worker: w}).Run(t.Context(), job, step, "hello")
			} else {
				out, err = (Codex{Worker: w, CodexHome: t.TempDir()}).Run(t.Context(), job, step, "hello")
			}
			if !errors.Is(err, stopErr) || out.Text != "done" {
				t.Fatal("lost cleanup error or turn", err)
			}
			end := out.Batch.Events[len(out.Batch.Events)-1].Observation
			if end.Status != "completed" || end.EndedAt.Before(stopped) {
				t.Fatal("cleanup changed or preceded turn outcome", end.Status)
			}
		})
	}
}
