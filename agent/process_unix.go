//go:build unix

package agent

import (
	"os/exec"
	"syscall"
	"time"
)

func prepareProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// execute closes the pipes before stopping the group and reaping its leader.
	cmd.Cancel = nil
}

func stopGroup(cmd *exec.Cmd) error {
	group := -cmd.Process.Pid
	if err := syscall.Kill(group, syscall.SIGTERM); err != nil {
		return cmd.Process.Kill()
	}
	// Descendants can outlive the group leader or ignore SIGTERM.
	time.Sleep(150 * time.Millisecond)
	return syscall.Kill(group, syscall.SIGKILL)
}
