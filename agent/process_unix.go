//go:build unix

package agent

import (
	"os/exec"
	"syscall"
	"time"
)

func prepareProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// The SDK controls cancellation and signals the group itself.
	cmd.Cancel = nil
}

func stopGroup(cmd *exec.Cmd) error {
	group := -cmd.Process.Pid
	if err := syscall.Kill(group, syscall.SIGTERM); err != nil {
		if err == syscall.ESRCH {
			return nil
		}
		return err
	}
	// Descendants can outlive the group leader or ignore SIGTERM.
	time.Sleep(150 * time.Millisecond)
	err := syscall.Kill(group, syscall.SIGKILL)
	if err == syscall.ESRCH {
		return nil
	}
	return err
}
