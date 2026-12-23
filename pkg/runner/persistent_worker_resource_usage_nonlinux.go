//go:build !linux
// +build !linux

package runner

import "github.com/buildbarn/bb-remote-execution/pkg/proto/resourceusage"

// measurePersistentWorkerResourceUsage is only implemented on Linux. Other
// platforms report no resource usage for persistent workers.
func measurePersistentWorkerResourceUsage(processID int) func() (*resourceusage.POSIXResourceUsage, int64) {
	return func() (*resourceusage.POSIXResourceUsage, int64) { return nil, 0 }
}

// killPersistentWorkerDescendants is a no-op on non-Linux, as /proc is not
// available for walking the parent process ID lineage.
func killPersistentWorkerDescendants(processID int) {}

// persistentWorkerHasRunningDescendants returns false on non-Linux, as /proc
// is not available for walking the parent process ID lineage.
func persistentWorkerHasRunningDescendants(processID int) bool { return false }
