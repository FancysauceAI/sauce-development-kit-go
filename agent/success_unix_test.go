//go:build unix

package agent

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSuccessfulTurnReapsChildren(t *testing.T) {
	dir := t.TempDir()
	w := Worker{Home: dir, Dir: dir}
	const command = `
(trap '' TERM; echo true; sleep 0.7; echo changed > changed) &
read line
echo finished > finished
`
	err := w.execute(t.Context(), "/bin/sh", []string{"-c", command}, nil, func(s stream) error {
		var ready bool
		_, err := s.read(&ready)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(750 * time.Millisecond)
	if _, err := os.Stat(filepath.Join(dir, "finished")); err != nil {
		t.Error("CLI could not finish its hook")
	}
	if _, err := os.Stat(filepath.Join(dir, "changed")); !os.IsNotExist(err) {
		t.Error("child survived successful turn")
	}
}
