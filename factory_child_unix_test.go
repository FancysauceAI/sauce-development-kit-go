//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package fancysauce

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// The parent owns stdin and kills this process only at a known disk boundary.
func TestOutboxChild(t *testing.T) {
	mode := os.Getenv("FACTORY_CHILD_MODE")
	if mode == "" {
		t.Skip("child process")
	}
	pause := func() {
		if _, err := os.Stdout.Write([]byte{'!'}); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(os.Stdin, make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
	}
	if mode == "recover" {
		pause()
	}
	offline := make(chan struct{})
	notify := sync.OnceFunc(func() { close(offline) })
	c, err := Init(Config{Warn: func(msg string) {
		if strings.Contains(msg, "503") {
			notify()
		}
	}, APIKey: "fs_test", Name: "scheduler", Endpoint: os.Getenv("FACTORY_TEST_URL"), FactoryOutbox: os.Getenv("FACTORY_TEST_DIR")})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	if mode != "recover" {
		f, err := c.Factory(Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool"})
		if err != nil {
			t.Fatal(err)
		}
		step := Step{Name: "build", LaunchID: "launch-" + mode, Handoff: &Handoff{Host: "origin", IntegrationID: "upstream", ExecutionID: "task"}}
		job := f.Job(mode)
		if mode == "observe" {
			_, err = job.Observe(ctx, step, Observation{StartedAt: time.Now(), Role: "agent", Status: "running"})
			if err == nil {
				err = c.ForceFlush(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			pause()
		} else {
			_, err = job.Codex(ctx, step, func(ctx context.Context, _ []string) (Result, error) {
				ReportProgress(ctx, Result{SessionID: "thread"})
				if mode == "offline" {
					select {
					case <-offline:
					case <-ctx.Done():
						t.Fatal("receiver did not report outage")
					}
				} else {
					if err := c.ForceFlush(ctx); err != nil {
						t.Fatal(err)
					}
				}
				if strings.HasPrefix(mode, "watchdog") {
					watch := step
					if mode == "watchdog-no-launch" {
						watch.LaunchID = ""
					}
					p := ctx.Value(progressKey{}).(*stepProgress)
					obs := p.start.Observation
					obs.Status, obs.EndedAt = "failed", time.Now().UTC()
					if _, err := job.Observe(ctx, watch, obs); err != nil {
						t.Fatal(err)
					}
					ReportProgress(ctx, Result{SessionID: "late"})
					if err := c.ForceFlush(ctx); err != nil {
						t.Fatal(err)
					}
				}
				if mode == "stored" {
					// Stop at the same save boundary used by enqueue, before it
					// unlinks the open record. No timing or polling race.
					p := ctx.Value(progressKey{}).(*stepProgress)
					obs := p.start.Observation
					obs.Status, obs.EndedAt = "failed", time.Now().UTC()
					end := p.event("finish", obs)
					if err := c.factory.save(&queuedRun{Batch: Batch{Events: []Event{end}}, file: finalPath(p.open)}); err != nil {
						t.Fatal(err)
					}
				}
				if mode != "completed" && mode != "outcome" {
					pause()
				}
				return Result{}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		if mode == "completed" || mode == "outcome" {
			if err := c.ForceFlush(ctx); err != nil {
				t.Fatal(err)
			}
			pause()
			if mode == "outcome" {
				if _, err := job.Outcome(ctx, step, Observation{Status: "failed"}); err != nil {
					t.Fatal(err)
				}
				pause()
			}
		}
	}
	if err := c.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestReleaseInheritedLock(t *testing.T) {
	c, err := Init(Config{APIKey: "fs_test", Endpoint: "http://127.0.0.1", FactoryOutbox: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Shutdown(t.Context())
	owner := c.factory.owner
	if owner == nil {
		t.Fatal("no owner")
	}
	// dup shares the open file description exactly as fork does. Keep
	// it open across Shutdown to model the interval before exec.
	fd, err := syscall.Dup(int(owner.Fd()))
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	if err := os.WriteFile(owner.Name()+"/pending", nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	next, err := lockOwner(owner.Name())
	if err != nil || next == nil {
		t.Fatal("inherited descriptor retained lock", err)
	}
	unlockOwner(next)
}

// ScanSoon advances just this client's first scan without changing the
// interval of other tests or waiting for a production timer.
func ScanSoon(c *Client) { c.factory.scanTimer.Reset(time.Millisecond) }

func Rescan(c *Client) { c.factory.rescan() }

func TestShutdownDuringScan(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	c, err := Init(Config{APIKey: "fs_test", Endpoint: "http://127.0.0.1", FactoryOutbox: t.TempDir(), Warn: func(msg string) {
		if strings.Contains(msg, "invalid factory open") {
			close(entered)
			<-release
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Shutdown(t.Context())
	q := &c.factory
	dir, err := os.MkdirTemp(q.dir, q.ownerPrefix())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dir+"/open-broken.json", nil, 0600); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); q.rescan() }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("scan did not reach foreign record")
	}
	if err := c.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if lock, err := lockOwner(q.owner.Name()); lock != nil || err != nil {
		t.Fatal("released owner during scan", err)
	}
	resume()
	<-done
	if _, err := os.Stat(q.owner.Name()); !os.IsNotExist(err) {
		t.Fatal("did not release owner after scan", err)
	}
}

func TestScanRefreshesOpenSteps(t *testing.T) {
	c, err := Init(Config{APIKey: "fs_test", Name: "scheduler", Endpoint: "http://127.0.0.1", FactoryOutbox: t.TempDir(), Warn: func(string) {}})
	if err != nil {
		t.Fatal(err)
	}
	f, err := c.Factory(Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool"})
	if err != nil {
		t.Fatal(err)
	}
	job, step := f.Job("job"), Step{Name: "build"}
	_, err = job.Codex(t.Context(), step, func(ctx context.Context, _ []string) (Result, error) {
		ReportProgress(ctx, Result{SessionID: "thread"})
		p := ctx.Value(progressKey{}).(*stepProgress)
		saved := func() openStep {
			data, err := os.ReadFile(p.open)
			var open openStep
			if err != nil || json.Unmarshal(data, &open) != nil {
				t.Fatal("unreadable open step", err)
			}
			return open
		}
		before := saved()
		// A delivery that a rejected key paused must not stop the refresh.
		c.factory.mu.Lock()
		paused := c.factory.paused
		c.factory.paused = errors.New("paused")
		c.factory.mu.Unlock()
		c.factory.rescan()
		c.factory.mu.Lock()
		c.factory.paused = paused
		c.factory.mu.Unlock()
		after := saved()
		if !after.Activity.After(before.Activity) || after.Start.Observation.SessionID != "thread" {
			t.Fatal("scan did not refresh the running step", before, after)
		}
		obs := p.start.Observation
		obs.Status, obs.EndedAt = "failed", time.Now().UTC()
		if _, err := job.Observe(ctx, step, obs); err != nil {
			t.Fatal(err)
		}
		c.factory.rescan()
		if _, err := os.Stat(p.open); !os.IsNotExist(err) {
			t.Fatal("scan reopened an ended step", err)
		}
		return Result{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_ = c.Shutdown(ctx)
}
