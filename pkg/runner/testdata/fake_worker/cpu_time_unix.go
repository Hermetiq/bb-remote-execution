//go:build darwin || freebsd || linux

package main

import (
	"syscall"
	"time"
)

// getCPUTime returns the amount of CPU time used by this process.
func getCPUTime() time.Duration {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		panic(err)
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}
