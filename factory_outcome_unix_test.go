//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package fancysauce_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestOutcomeRetiresOpenStep(t *testing.T) {
	for _, failRemoval := range []bool{false, true} {
		name := "write"
		if failRemoval {
			name = "write-and-removal"
		}
		t.Run(name, func(t *testing.T) {
			var r outcomeReceiver
			dir := t.TempDir()
			var job fs.Job
			var owner string
			step := fs.Step{Name: "build"}
			checkRetired := func() {
				t.Helper()
				if paths, err := filepath.Glob(filepath.Join(owner, "open-*.json")); err != nil || len(paths) != 0 {
					t.Error("stale open record can cancel this verdict after a crash", paths, err)
				}
			}
			warn := func(msg string) {
				if !strings.Contains(msg, "cannot persist") {
					return
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				if failRemoval {
					if _, err := job.Outcome(ctx, step, fs.Observation{Status: "failed"}); err == nil {
						t.Fatal("accepted verdict while open record could not be removed")
					}
					if err := os.Remove(owner); err != nil {
						t.Fatal(err)
					}
					if err := os.Rename(owner+".moved", owner); err != nil {
						t.Fatal(err)
					}
				} else {
					checkRetired()
					if err := os.Chmod(owner, 0700); err != nil {
						t.Fatal(err)
					}
				}
				// A warning callback can report a verdict synchronously. At
				// return, even a kill before Shutdown must be safe.
				if _, err := job.Outcome(ctx, step, fs.Observation{Status: "succeeded"}); err != nil {
					t.Fatal(err)
				}
				checkRetired()
			}
			c, f := deliveryClient(t, fs.Config{Endpoint: r.endpoint(t), FactoryOutbox: dir, Warn: warn})
			job, owner = f.Job("job"), batchDir(t, dir)
			_, err := job.Claude(t.Context(), step, func(ctx context.Context, _ []string) (fs.Result, error) {
				if err := c.ForceFlush(ctx); err != nil {
					t.Fatal(err)
				}
				if failRemoval {
					if err := os.Rename(owner, owner+".moved"); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(owner, nil, 0600); err != nil {
						t.Fatal(err)
					}
				} else if err := os.Chmod(owner, 0755); err != nil {
					t.Fatal(err)
				}
				return fs.Result{}, nil
			})
			if err != nil || c.Shutdown(t.Context()) == nil {
				t.Fatal("expected successful worker and outbox error", err)
			}
			r.check(t, "succeeded", 3)
		})
	}
}

func TestOutcomeBeforeRecovery(t *testing.T) {
	var r outcomeReceiver
	cfg := fs.Config{FactoryOutbox: t.TempDir(), Endpoint: factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		for _, e := range b.Events {
			if e.Observation.Status == "cancelled" {
				t.Error("sent a cancellation despite the known verdict")
				w.WriteHeader(403)
				return
			}
		}
		r.receive(w, b)
	})}
	child := startChild(t, cfg, "dead")
	c, f := deliveryClient(t, cfg)
	// The replacement knows the verdict before it claims the old outbox.
	obs := r.check(t, "running", 2)
	obs.Status = "failed"
	step := fs.Step{Name: "build", Handoff: &fs.Handoff{Host: "origin", IntegrationID: "upstream", ExecutionID: "task"}}
	if _, err := f.Job("dead").Outcome(t.Context(), step, obs); err != nil {
		t.Fatal(err)
	}
	if err := c.ForceFlush(t.Context()); err != nil {
		t.Fatal(err)
	}
	child.kill(t)
	fs.Rescan(c)
	if err := c.Shutdown(t.Context()); err != nil {
		t.Error(err)
	}
	if entries, err := os.ReadDir(cfg.FactoryOutbox); err != nil || len(entries) != 0 {
		t.Error("recovered cancellation left on disk", entries, err)
	}
	r.check(t, "failed", 3)
}

func TestOutcomeWaitsForCompletion(t *testing.T) {
	var r outcomeReceiver
	dir := t.TempDir()
	held, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	c, f := deliveryClient(t, fs.Config{Endpoint: r.endpoint(t), FactoryOutbox: dir, Warn: func(msg string) {
		if strings.Contains(msg, "cannot persist") {
			close(held)
			<-release
		}
	}})
	job, step := f.Job("job"), fs.Step{Name: "build"}
	owner := batchDir(t, dir)
	_, err := job.Codex(t.Context(), step, func(ctx context.Context, _ []string) (fs.Result, error) {
		if err := c.ForceFlush(ctx); err != nil {
			t.Fatal(err)
		}
		start := r.check(t, "running", 1)
		// Hold a real progress write in Warn. Observe can claim the finish,
		// but cannot write it until the progress callback releases the step.
		if err := os.Chmod(owner, 0755); err != nil {
			t.Fatal(err)
		}
		go fs.ReportProgress(ctx, fs.Result{SessionID: "session"})
		select {
		case <-held:
		case <-time.After(time.Second):
			t.Fatal("progress write did not pause")
		}
		if err := os.Chmod(owner, 0700); err != nil {
			t.Fatal(err)
		}
		start.Status, start.EndedAt = "completed", time.Now()
		finished := make(chan error, 1)
		go func() { _, err := job.Observe(ctx, step, start); finished <- err }()
		// An early call can still see the running worker. Retry until the
		// watchdog has claimed its end and the verdict reaches the wait.
		outcome := func(ctx context.Context, status string) <-chan error {
			done := make(chan error, 1)
			go func() {
				for {
					_, err := job.Outcome(ctx, step, fs.Observation{Status: status})
					if !errors.Is(err, fs.ErrObservationConflict) {
						done <- err
						return
					}
					time.Sleep(time.Millisecond)
				}
			}()
			return done
		}
		wait, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		select {
		case err := <-outcome(wait, "failed"):
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Error("verdict returned before completion write", err)
			}
		case <-time.After(time.Second):
			t.Error("verdict ignored its deadline")
		}
		live, stop := context.WithTimeout(ctx, 2*time.Second)
		defer stop()
		blocked := &waitingContext{Context: live, waiting: make(chan struct{})}
		pending := outcome(blocked, "succeeded")
		select {
		case err := <-pending:
			t.Fatal("verdict escaped blocked completion", err)
		case <-blocked.waiting:
		case <-live.Done():
			t.Fatal("verdict never reached the completion wait")
		}
		resume()
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
		if err := <-pending; err != nil {
			t.Fatal("cancelled wait claimed the verdict", err)
		}
		return fs.Result{}, nil
	})
	if err != nil || c.Shutdown(t.Context()) == nil {
		t.Fatal("expected progress write error", err)
	}
	r.check(t, "succeeded", 4)
}

func TestRecoveryOwnerOrder(t *testing.T) {
	for _, tc := range []struct{ name, suffix, status string }{
		{"open-first", "!", "succeeded"},
		{"outcome-first", "z", "succeeded"},
		{"stored-end", "!", "completed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r outcomeReceiver
			var paused atomic.Bool
			cfg := fs.Config{FactoryOutbox: t.TempDir(), Endpoint: factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
				if paused.Load() {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				r.receive(w, b)
			})}
			child := startChild(t, cfg, "dead")
			open := batchDir(t, cfg.FactoryOutbox)
			obs := r.check(t, "running", 2)
			paused.Store(true)
			c, f := deliveryClient(t, cfg)
			step := fs.Step{Name: "build", Handoff: &fs.Handoff{Host: "origin", IntegrationID: "upstream", ExecutionID: "task"}}
			obs.Status, obs.EndedAt = tc.status, time.Now()
			report := f.Job("dead").Outcome
			if tc.status == "completed" {
				report = f.Job("dead").Observe
			}
			if _, err := report(t.Context(), step, obs); err != nil {
				t.Fatal(err)
			}
			if c.Shutdown(t.Context()) == nil {
				t.Fatal("expected undelivered report")
			}
			child.kill(t)
			// Sort the abandoned owner before or after the numeric suffix
			// of the second owner. Both directories are now unlocked.
			if err := os.Rename(open, open[:strings.LastIndex(open, "-")+1]+tc.suffix); err != nil {
				t.Fatal(err)
			}
			paused.Store(false)
			next, _ := deliveryClient(t, cfg)
			if err := next.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			r.check(t, tc.status, 3)
			if files, err := os.ReadDir(cfg.FactoryOutbox); err != nil || len(files) != 0 {
				t.Error("outbox not drained", files, err)
			}
		})
	}
}
