package cleaner_test

import (
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/buildbarn/bb-remote-execution/pkg/cleaner"
	"github.com/stretchr/testify/require"
)

func TestSystemProcessTable(t *testing.T) {
	// TODO: Implement this functionality on non-Linux platforms.
	if runtime.GOOS == "freebsd" || runtime.GOOS == "windows" {
		return
	}

	processes, err := cleaner.SystemProcessTable.GetProcesses()
	require.NoError(t, err)

	// The returned process table should contain the currently
	// running process. The user ID and creation time should also be
	// sensible.
	// TODO: Doesn't testify provide a require.Contains() that takes
	// a custom matcher function?
	found := false
	processID := os.Getpid()
	for _, process := range processes {
		if process.ProcessID == processID {
			found = true
			require.Equal(t, os.Getuid(), process.UserID)
			require.True(t, process.CreationTime.After(time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)))
			require.False(t, process.CreationTime.After(time.Now()))
			break
		}
	}
	require.True(t, found)
}

// TestSystemProcessTablePreexistingProcessNotMarkedAsNew is a
// regression test for a bug in the Linux procfs backend where
// Process.CreationTime was taken from the ctime of the /proc/<pid>
// directory inode. The kernel stamps that inode with the current time
// on the first lookup (and again after the dentry/inode caches are
// evicted), so a pre-existing same-UID process would appear to have
// been created "now" and be killed by bb_runner's cleaner, which only
// keeps processes whose CreationTime is after its own startup time.
//
// The test reproduces the filter used by cmd/bb_runner against a
// long-lived process that, like a system daemon, predates bb_runner's
// startup time, and asserts two complementary properties:
//
//  1. The reported CreationTime is not after bb_runner's startup time,
//     so the cleaner's filter would never match (and SIGKILL) it.
//  2. The reported CreationTime equals the process's real start time,
//     computed independently from /proc/<pid>/stat field 22 ("starttime"
//     in clock ticks since boot) plus the boot time from /proc/stat --
//     i.e. it is not derived from the directory inode's ctime.
func TestSystemProcessTablePreexistingProcessNotMarkedAsNew(t *testing.T) {
	// TODO: Implement this functionality on non-Linux platforms.
	if runtime.GOOS == "freebsd" || runtime.GOOS == "windows" {
		return
	}

	// Spawn a long-lived process that, like a system daemon, predates
	// bb_runner's startup time.
	sleepCmd := exec.Command("sleep", "30")
	require.NoError(t, sleepCmd.Start())
	defer func() {
		_ = sleepCmd.Process.Kill()
		_, _ = sleepCmd.Process.Wait()
	}()
	childPID := sleepCmd.Process.Pid

	// Give the child a moment to start, then record bb_runner's
	// startup time. The child strictly predates it, so the cleaner's
	// "spawned after startup" filter must never match it.
	time.Sleep(200 * time.Millisecond)
	startupTime := time.Now()

	// Deliberately delay the first scan until well after startupTime.
	// The kernel stamps a /proc/<pid> directory inode with the current
	// time the first time it is looked up. The buggy implementation
	// would therefore report the child's CreationTime as approximately
	// this scan time (i.e. after startupTime), matching the filter and
	// causing bb_runner to SIGKILL a process that predates it. The
	// fixed implementation reports the child's real start time.
	time.Sleep(500 * time.Millisecond)
	scanTime := time.Now()

	processes, err := cleaner.SystemProcessTable.GetProcesses()
	require.NoError(t, err)

	var process *cleaner.Process
	for j := range processes {
		if processes[j].ProcessID == childPID {
			process = &processes[j]
			break
		}
	}
	require.NotNil(t, process, "child %d not present in the process table", childPID)
	require.Equal(t, os.Getuid(), process.UserID)

	// (1) The cleaner's filter: a pre-existing process must not be
	// reported as created after bb_runner's startup time.
	require.False(t,
		process.CreationTime.After(startupTime),
		"child %d has CreationTime %v after startupTime %v (scanned at %v); "+
			"bb_runner would SIGKILL a process that predates it",
		childPID, process.CreationTime, startupTime, scanTime)

	// (2) The reported CreationTime must equal the process's real
	// start time, independently derived from /proc/<pid>/stat and
	// /proc/stat -- never the directory inode's ctime. The buggy
	// implementation would report the scan time here, which differs
	// from the real start time by the delay introduced above.
	realStartTime, err := readRealProcessStartTime(childPID)
	require.NoError(t, err)
	require.WithinDuration(t,
		realStartTime, process.CreationTime, 100*time.Millisecond,
		"child %d has CreationTime %v; expected the real start time %v read from /proc/<pid>/stat",
		childPID, process.CreationTime, realStartTime)

	// Sanity: the reported CreationTime is a recent, non-future time.
	require.True(t,
		process.CreationTime.Before(time.Now()),
		"child %d has CreationTime %v in the future", childPID, process.CreationTime)
}

// readRealProcessStartTime computes the start time of the process with
// the given pid directly from /proc, independently of the cleaner
// package. The start time is read from field 22 ("starttime") of
// /proc/<pid>/stat, expressed in clock ticks since boot, and added to
// the system boot time read from the "btime" line of /proc/stat.
//
// It is used as an oracle for the real process start time so that the
// regression test can confirm the cleaner reports the real start time
// rather than the ctime of the /proc/<pid> directory inode.
func readRealProcessStartTime(pid int) (time.Time, error) {
	btimeBytes, err := os.ReadFile("/proc/stat")
	if err != nil {
		return time.Time{}, err
	}
	var bootTime time.Time
	for _, line := range strings.Split(string(btimeBytes), "\n") {
		if !strings.HasPrefix(line, "btime ") {
			continue
		}
		btime, err := strconv.ParseInt(line[len("btime "):], 10, 64)
		if err != nil {
			return time.Time{}, err
		}
		bootTime = time.Unix(btime, 0)
		break
	}
	if bootTime.IsZero() {
		return time.Time{}, fmt.Errorf("btime not found in /proc/stat")
	}

	statBytes, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return time.Time{}, err
	}
	stat := string(statBytes)
	rightParen := strings.LastIndexByte(stat, ')')
	if rightParen < 0 {
		return time.Time{}, fmt.Errorf("no closing parenthesis in /proc/%d/stat", pid)
	}
	fields := strings.Fields(stat[rightParen+1:])
	// Fields (1-indexed): 1=pid, 2=comm, 3=state, ..., 22=starttime.
	// Having stripped pid and comm, field 22 lives at index 19.
	const startTimeFieldIndex = 19
	if len(fields) <= startTimeFieldIndex {
		return time.Time{}, fmt.Errorf("too few fields in /proc/%d/stat", pid)
	}
	ticks, err := strconv.ParseInt(fields[startTimeFieldIndex], 10, 64)
	if err != nil {
		return time.Time{}, err
	}
	const clockTicksPerSecond = 100
	return bootTime.Add(time.Duration(ticks) * time.Second / clockTicksPerSecond), nil
}
