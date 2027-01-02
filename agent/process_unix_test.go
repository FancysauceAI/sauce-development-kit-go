//go:build unix

package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestWorkerCancellationStopsGroup(t *testing.T) {
	checkWorkerGroup(t, context.Canceled)
}

func TestWorkerErrorStopsGroup(t *testing.T) {
	checkWorkerGroup(t, errors.New("invalid worker reply"))
}

func checkWorkerGroup(t *testing.T, want error) {
	t.Helper()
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
		if want != context.Canceled {
			return want
		}
		cancel()
		_, err := s.read(&ready)
		return err
	})
	if !errors.Is(err, want) {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "stopped")); err != nil {
		t.Fatal("missing graceful stop", err)
	}
	time.Sleep(650 * time.Millisecond)
	if _, err := os.Stat(filepath.Join(dir, "changed")); !os.IsNotExist(err) {
		t.Fatal("child survived worker failure", err)
	}
}

func TestGroupPermissionAfterLeaderExit(t *testing.T) {
	// macOS can return EPERM while the group contains only an unreaped
	// zombie. Exercise the signal result on other Unix systems too.
	exited := make(chan struct{})
	time.AfterFunc(10*time.Millisecond, func() { close(exited) })
	if err := localStopError(syscall.EPERM, exited); err != nil {
		t.Error("reported an exited group as running", err)
	}
	if err := localStopError(syscall.EPERM, make(chan struct{})); !errors.Is(err, syscall.EPERM) {
		t.Error("lost genuine permission error", err)
	}
}
