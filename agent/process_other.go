//go:build !unix

package agent

import "os/exec"

func prepareProcess(cmd *exec.Cmd)  {}
func stopGroup(cmd *exec.Cmd) error { return cmd.Process.Kill() }
