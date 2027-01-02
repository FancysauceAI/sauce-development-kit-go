//go:build unix

package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWorkerCancellationStopsGroup(t *testing.T) {
	dir := t.TempDir()
	w := Worker{Home: dir, Dir: dir}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	const command = `
trap 'echo stopped > stopped; exit' TERM
(
	trap '' TERM
	echo true
	sleep 0.6
	echo changed > changed
) &
wait`
	err := w.execute(ctx, "/bin/sh", []string{"-c", command}, nil, func(s stream) error {
		var ready bool
		if _, err := s.read(&ready); err != nil || !ready {
			t.Fatal("child not ready", err)
		}
		cancel()
		_, err := s.read(&ready)
		return err
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "stopped")); err != nil {
		t.Fatal("missing graceful stop", err)
	}
	time.Sleep(650 * time.Millisecond)
	if _, err := os.Stat(filepath.Join(dir, "changed")); !os.IsNotExist(err) {
		t.Fatal("child survived cancellation", err)
	}
}
