//go:build windows

package main

import (
	"time"
)

var startTime = time.Now()

// getCPUTime returns the time since startup, as resource usage of
// persistent workers is not measured on Windows.
func getCPUTime() time.Duration {
	return time.Since(startTime)
}
