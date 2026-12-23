//go:build !windows
// +build !windows

package main

import (
	"os/exec"
	"syscall"
)

// escapeProcessGroup starts the child process in a new session, so that it
// leaves the worker's process group. This simulates daemonized helper
// processes that call setsid() or setpgid(0, 0).
func escapeProcessGroup(command *exec.Cmd) {
	command.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
}
