//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package fancysauce_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

type stepChild struct {
	cmd    *exec.Cmd
	input  io.WriteCloser
	output io.Reader
}

func startChild(t *testing.T, cfg fs.Config, mode string) stepChild {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	target := "TestOutboxChild"
	if strings.HasPrefix(mode, "launcher-") {
		target = "TestLauncherChild"
	}
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+target+"$")
	cmd.Env = append(os.Environ(), "FACTORY_CHILD_MODE="+mode, "FACTORY_TEST_URL="+cfg.Endpoint, "FACTORY_TEST_DIR="+cfg.FactoryOutbox)
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		if cmd.ProcessState == nil {
			_ = cmd.Wait()
		}
	})
	child := stepChild{cmd, input, output}
	child.ready(t)
	return child
}

func (c stepChild) ready(t *testing.T) {
	t.Helper()
	var ready [1]byte
	if _, err := io.ReadFull(c.output, ready[:]); err != nil || ready[0] != '!' {
		t.Fatal("child did not reach barrier", err)
	}
}

func (c stepChild) kill(t *testing.T) {
	t.Helper()
	if err := c.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	var exit *exec.ExitError
	if !errors.As(c.cmd.Wait(), &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatal("child was not killed")
	}
}

func (c stepChild) resume(t *testing.T) {
	t.Helper()
	if _, err := c.input.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
}

type stepReceiver struct {
	mu      sync.Mutex
	events  []fs.Event
	offline atomic.Bool
}

func (r *stepReceiver) config(t *testing.T) fs.Config {
	return fs.Config{FactoryOutbox: t.TempDir(), Endpoint: factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		if r.offline.Load() {
			w.WriteHeader(503)
			return
		}
		r.mu.Lock()
		r.events = append(r.events, b.Events...)
		r.mu.Unlock()
		w.WriteHeader(204)
	})}
}

func (r *stepReceiver) check(t *testing.T, job, status string) fs.Event {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	var end fs.Event
	var started time.Time
	var n int
	for _, e := range r.events {
		o := e.Observation
		if o.JobID != job {
			continue
		}
		if o.Status == "running" {
			started = o.StartedAt
			continue
		}
		n++
		end = e
	}
	if started.IsZero() || (status == "" && n != 0) || (status != "" && (n != 1 || end.Observation.Status != status || !end.Observation.StartedAt.Equal(started))) {
		t.Fatalf("%s: got %d ends (%s), want %q with original start", job, n, end.Observation.Status, status)
	}
	return end
}

func recoverSteps(t *testing.T, cfg fs.Config) {
	t.Helper()
	c, _ := deliveryClient(t, cfg)
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestKilledStepAndLiveOwner(t *testing.T) {
	var r stepReceiver
	cfg := r.config(t)
	live := startChild(t, cfg, "live")
	dead := startChild(t, cfg, "dead")
	dead.kill(t)
	killed := time.Now()
	other := cfg
	other.Endpoint = factoryReceiver(t, func(w http.ResponseWriter, _ fs.Batch) { t.Error("crossed endpoints"); w.WriteHeader(204) })
	recoverSteps(t, other)
	r.check(t, "dead", "")
	var warning atomic.Bool
	cfg.Warn = func(msg string) {
		if strings.Contains(msg, "new attempt") {
			warning.Store(true)
		}
	}
	c, f := deliveryClient(t, cfg)
	if err := c.ForceFlush(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.check(t, "live", "")
	end := r.check(t, "dead", "cancelled")
	parts, _ := json.Marshal([]string{"finish", "tenant", "scheduler", "worker", "launch-dead"})
	if end.EventKey != fmt.Sprintf("%x", sha256.Sum256(parts)) {
		t.Fatal("recovery changed the normal finish key")
	}
	o := end.Observation
	if o.EndedAt.Before(o.StartedAt) || o.EndedAt.After(killed) || len(o.Links) != 2 || o.Links[0].Kind != "handoff" || o.Links[1].ID != "thread" {
		t.Fatal("lost progress or incorrect end time")
	}
	step := fs.Step{Name: "build", LaunchID: "launch-dead"}
	job := f.Job("dead")
	o.Status = "failed"
	if _, err := job.Observe(t.Context(), step, o); !errors.Is(err, fs.ErrObservationConflict) {
		t.Fatal("forgot automatic end", err)
	}
	called := false
	_, err := job.Claude(t.Context(), step, func(context.Context, []string) (fs.Result, error) { called = true; return fs.Result{}, nil })
	if err != nil || !called || !warning.Load() {
		t.Fatal("reused attempt blocked work or missed warning", err)
	}
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	live.resume(t)
	if err := live.cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	recoverSteps(t, cfg)
	r.check(t, "live", "completed")
	r.check(t, "dead", "cancelled")
	if files, err := os.ReadDir(cfg.FactoryOutbox); err != nil || len(files) != 0 {
		t.Fatal("left owner folders", err)
	}
}

func TestConcurrentKillRecovery(t *testing.T) {
	var r stepReceiver
	cfg := r.config(t)
	stored := startChild(t, cfg, "stored")
	observed := startChild(t, cfg, "observe")
	r.offline.Store(true)
	startChild(t, cfg, "offline").kill(t)
	stored.kill(t)
	observed.kill(t)
	r.offline.Store(false)
	a, b := startChild(t, cfg, "recover"), startChild(t, cfg, "recover")
	a.resume(t)
	b.resume(t)
	for _, c := range []stepChild{a, b} {
		if err := c.cmd.Wait(); err != nil {
			t.Fatal(err)
		}
	}
	recoverSteps(t, cfg)
	r.check(t, "stored", "failed")
	r.check(t, "observe", "")
	r.check(t, "offline", "cancelled")
}

func TestBrokenOpenStep(t *testing.T) {
	var r stepReceiver
	cfg := r.config(t)
	startChild(t, cfg, "broken").kill(t)
	files, err := filepath.Glob(filepath.Join(cfg.FactoryOutbox, ".client-*", "open-*.json"))
	if err != nil || len(files) != 1 {
		t.Fatal("missing open step", err)
	}
	data, err := os.ReadFile(files[0])
	if err != nil || !json.Valid(data) {
		t.Fatal("invalid open step")
	}
	if err := os.WriteFile(files[0], data[:len(data)/2], 0600); err != nil {
		t.Fatal(err)
	}
	var warned atomic.Bool
	cfg.Warn = func(string) { warned.Store(true) }
	recoverSteps(t, cfg)
	if !warned.Load() {
		t.Fatal("corruption went unnoticed")
	}
	r.check(t, "broken", "")
}

func TestShutdownRetainsStepLock(t *testing.T) {
	var r stepReceiver
	cfg := r.config(t)
	c, f := deliveryClient(t, cfg)
	var replacement *fs.Client
	// Keep an exec'd child alive across Shutdown. Inheriting the owner's
	// descriptor would prevent the next client from claiming the final.
	child := exec.CommandContext(t.Context(), "/bin/cat")
	stdin, err := child.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { stdin.Close(); _ = child.Wait() }()
	_, err = f.Job("late").Claude(t.Context(), fs.Step{Name: "build"}, func(ctx context.Context, _ []string) (fs.Result, error) {
		if err := c.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		replacement, _ = deliveryClient(t, cfg)
		r.check(t, "late", "")
		return fs.Result{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	fs.Rescan(replacement)
	if err := replacement.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.check(t, "late", "completed")
}

func TestKilledWithoutOutbox(t *testing.T) {
	var r stepReceiver
	cfg := r.config(t)
	cfg.FactoryOutbox = ""
	startChild(t, cfg, "manual").kill(t)
	c, f := deliveryClient(t, cfg)
	r.check(t, "manual", "")
	r.mu.Lock()
	start := r.events[0].Observation
	r.mu.Unlock()
	start.Status, start.EndedAt = "failed", time.Now()
	if _, err := f.Job("manual").Observe(t.Context(), fs.Step{Name: "build", LaunchID: "launch-manual"}, start); err != nil {
		t.Fatal(err)
	}
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.check(t, "manual", "failed")
}

func TestOverlappingRestart(t *testing.T) {
	var r stepReceiver
	cfg := r.config(t)
	neighbor := startChild(t, cfg, "neighbor")
	r.offline.Store(true)
	waiting := startChild(t, cfg, "offline")
	a, _ := deliveryClient(t, cfg)
	b, _ := deliveryClient(t, cfg)
	neighbor.kill(t)
	waiting.kill(t)
	r.offline.Store(false)
	fs.ScanSoon(a)
	fs.ScanSoon(b)
	deadline := time.Now().Add(2 * time.Second)
	for {
		r.mu.Lock()
		n := 0
		for _, e := range r.events {
			if e.Observation.Status == "cancelled" {
				n++
			}
		}
		r.mu.Unlock()
		if n >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("replacement missed unlocked neighbors")
		}
		time.Sleep(5 * time.Millisecond)
	}
	for _, c := range []*fs.Client{a, b} {
		if err := c.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	r.check(t, "neighbor", "cancelled")
	r.check(t, "offline", "cancelled")
}

func TestWatchdogBeforeKill(t *testing.T) {
	for _, mode := range []string{"watchdog", "watchdog-no-launch"} {
		t.Run(mode, func(t *testing.T) {
			var r stepReceiver
			cfg := r.config(t)
			startChild(t, cfg, mode).kill(t)
			recoverSteps(t, cfg)
			r.check(t, mode, "failed")
		})
	}
}

func TestFinalInMemoryWhenDiskFails(t *testing.T) {
	var r stepReceiver
	cfg := r.config(t)
	c, f := deliveryClient(t, cfg)
	owner := batchDir(t, cfg.FactoryOutbox)
	_, err := f.Job("disk").Claude(t.Context(), fs.Step{Name: "build"}, func(ctx context.Context, _ []string) (fs.Result, error) {
		if err := c.ForceFlush(ctx); err != nil {
			t.Fatal(err)
		}
		// A file in place of the directory makes both save and unlink
		// fail, even for a user with elevated filesystem permissions.
		if err := os.Rename(owner, owner+".moved"); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(owner, nil, 0600); err != nil {
			t.Fatal(err)
		}
		return fs.Result{}, nil
	})
	if err != nil || c.ForceFlush(t.Context()) == nil {
		t.Fatal("expected successful work and outbox error", err)
	}
	r.check(t, "disk", "completed")
	if err := os.Remove(owner); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(owner+".moved", owner); err != nil {
		t.Fatal(err)
	}
	_ = c.Shutdown(t.Context())
	recoverSteps(t, cfg)
	r.check(t, "disk", "completed")
}

func TestOutcomeRecovery(t *testing.T) {
	for _, tc := range []struct {
		mode, status string
		count        int
	}{
		{"dead", "cancelled", 3},
		{"completed", "completed", 3},
		{"outcome", "failed", 4},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			var r outcomeReceiver
			cfg := fs.Config{Endpoint: r.endpoint(t), FactoryOutbox: t.TempDir()}
			child := startChild(t, cfg, tc.mode)
			if tc.mode == "outcome" {
				r.offline.Store(true)
				child.resume(t)
				child.ready(t)
			}
			child.kill(t)
			r.offline.Store(false)
			c, f := deliveryClient(t, cfg)
			if tc.mode != "completed" {
				job := f.Job(tc.mode)
				if _, err := job.Outcome(t.Context(), fs.Step{Name: "build"}, fs.Observation{Status: "succeeded"}); !errors.Is(err, fs.ErrObservationConflict) {
					t.Fatal("forgot final status", err)
				}
			}
			if err := c.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			r.check(t, tc.status, tc.count)
			if tc.mode == "outcome" {
				// Reproduce the child's verdict from a fresh client after the
				// outbox has drained, without any saved session details.
				next, f := deliveryClient(t, cfg)
				step := fs.Step{Name: "build", Handoff: &fs.Handoff{Host: "origin", IntegrationID: "upstream", ExecutionID: "task"}}
				if _, err := f.Job(tc.mode).Outcome(t.Context(), step, fs.Observation{Status: tc.status}); err != nil {
					t.Fatal(err)
				}
				if err := next.Shutdown(t.Context()); err != nil {
					t.Fatal(err)
				}
				r.check(t, tc.status, tc.count+1)
			}
		})
	}
}
