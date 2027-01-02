package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

type recorder struct{ bytes.Buffer }

func (*recorder) Close() error { return nil }

func TestWorkerIsolationAndCancellation(t *testing.T) {
	if os.Getenv("AGENT_TEST_CHILD") == "yes" {
		fmt.Println(os.Getenv("FANCYSAUCE_API_KEY") == "")
		_, _ = io.Copy(io.Discard, os.Stdin)
		return
	}
	t.Setenv("FANCYSAUCE_API_KEY", "fs_test_parent")
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	w := Worker{Home: t.TempDir(), Dir: t.TempDir(), Timeout: 10 * time.Second}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err = w.execute(ctx, bin, []string{"-test.run=^TestWorkerIsolationAndCancellation$"}, []string{"AGENT_TEST_CHILD=yes"}, func(s stream) error {
		var isolated bool
		if _, err := s.read(&isolated); err != nil {
			return err
		}
		if !isolated {
			t.Error("worker inherited SDK key")
		}
		cancel()
		_, err := s.read(&isolated)
		return err
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestRunDeliversFailedTurns(t *testing.T) {
	var received sync.Map
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b fs.Batch
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
			t.Error(err)
		}
		for _, event := range b.Events {
			received.Store(event.EventKey, event.Observation.Status)
		}
		w.WriteHeader(204)
	}))
	defer server.Close()
	c, err := fs.Init(fs.Config{APIKey: "fs_test", Endpoint: server.URL, Name: "scheduler"})
	if err != nil {
		t.Fatal(err)
	}
	f, err := c.Factory(fs.Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool"})
	if err != nil {
		t.Fatal(err)
	}
	w := Worker{Home: t.TempDir(), Dir: t.TempDir(), Model: "test", APIKey: "provider", Executable: filepath.Join(t.TempDir(), "missing")}
	var keys []string
	for i, run := range []func(context.Context, fs.Job, fs.Step, string) (Result, error){
		Claude{Worker: w}.Run,
		Codex{Worker: w}.Run,
	} {
		out, err := run(t.Context(), f.Job("job"), fs.Step{Name: "build", Attempt: i + 1}, "hello")
		if !errors.Is(err, os.ErrNotExist) || len(out.Batch.Events) != 2 {
			t.Fatal("expected worker start failure and batch", err)
		}
		keys = append(keys, out.Batch.Events[1].EventKey)
	}
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		if status, _ := received.Load(key); status != "failed" {
			t.Error("missing failed turn", key)
		}
	}
}

func TestRunWithoutFactoryAttribution(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fixture requires a POSIX shell")
	}
	c, err := fs.Init(fs.Config{APIKey: "fs_test", DisableFactoryAttribution: true})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Shutdown(t.Context())
	f, err := c.Factory(fs.Deployment{})
	if err != nil {
		t.Fatal(err)
	}
	w := Worker{Home: t.TempDir(), Dir: t.TempDir(), Model: "test", APIKey: "provider", Executable: filepath.Join(t.TempDir(), "worker"), Ephemeral: true}
	const worker = `#!/bin/sh
set -eu
if env | grep -Eq '^(FANCYSAUCE_FACTORY_|SOUS_RUN_ID=|SOUS_LAUNCH_ID=)'; then exit 1; fi
read_frame() {
  IFS= read -r line
  case "$line" in *"$1"*) ;; *) exit 1;; esac
}
if [ "$1" = app-server ]; then
  test -d "$CODEX_HOME"
  read_frame initialize
  echo '{"id":1,"result":{}}'
  read_frame initialized
  read_frame thread/start
  case "$line" in *'"ephemeral":true'*) ;; *) exit 1;; esac
  echo '{"id":2,"result":{"thread":{"id":"thread"},"modelProvider":"factory"}}'
  read_frame hello
  echo '{"id":3,"result":{"turn":{"id":"turn"}}}'
  echo '{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"turn","status":"completed","items":[{"type":"agentMessage","text":"answer"}]}}}'
else
  case "$*" in *--no-session-persistence*) ;; *) exit 1;; esac
  read_frame initialize
  echo '{"type":"control_response","response":{"request_id":"startup","subtype":"success","response":{}}}'
  read_frame hello
  echo '{"type":"system","subtype":"init","session_id":"session"}'
  echo '{"type":"result","subtype":"success","session_id":"session","result":"answer"}'
fi
`
	if err := os.WriteFile(w.Executable, []byte(worker), 0700); err != nil {
		t.Fatal(err)
	}
	for _, run := range []func(context.Context, fs.Job, fs.Step, string) (Result, error){
		Claude{Worker: w}.Run,
		Codex{Worker: w}.Run,
	} {
		out, err := run(t.Context(), f.Job(""), fs.Step{}, "hello")
		if err != nil || out.Text != "answer" || !json.Valid(out.Native) || len(out.Batch.Events) != 0 {
			t.Fatalf("unexpected result %+v or error %v", out, err)
		}
	}
}
func (w Worker) execute(ctx context.Context, binary string, args, env []string, run func(stream) error) error {
	turn, cleanup := w.executeTurn(ctx, binary, args, env, nil, run)
	return withCleanup(turn, cleanup)
}
