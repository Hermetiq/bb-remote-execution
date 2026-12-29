//go:build windows
// +build windows

package main

import "os/exec"

// escapeProcessGroup is a no-op on Windows, as sessions and process groups
// are not available through SysProcAttr.
func escapeProcessGroup(command *exec.Cmd) {}
