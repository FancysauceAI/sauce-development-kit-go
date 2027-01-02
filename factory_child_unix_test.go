//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package fancysauce

import (
	"context"
	"io"
	"os"
	"strings"
	"sync"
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
		f, err := c.Factory(Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool", InstallID: "install"})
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
				if mode == "stored" {
					// Stop at the same save boundary used by enqueue, before it
					// unlinks the open record. No timing or polling race.
					p := ctx.Value(progressKey{}).(*stepProgress)
					obs := p.linked(p.start.Observation)
					obs.Status, obs.EndedAt = "failed", time.Now().UTC()
					end := p.event("finish", obs)
					if err := c.factory.save(&queuedRun{Batch: Batch{Events: []Event{end}}, file: finalPath(p.open)}); err != nil {
						t.Fatal(err)
					}
				}
				pause()
				return Result{}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := c.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}
