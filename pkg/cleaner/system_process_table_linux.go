//go:build linux
// +build linux

package cleaner

import (
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/buildbarn/bb-storage/pkg/util"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// clockTicksPerSecond is the frequency, in Hertz, at which the Linux
// kernel increments the per-process accounting counters reported in
// /proc/<pid>/stat. On all architectures supported by Go this equals
// USER_HZ, which is 100 Hz. It is used to convert the "starttime" field
// (field 22) of /proc/<pid>/stat, which is expressed in clock ticks
// since boot, into seconds.
const clockTicksPerSecond = 100

type systemProcessTable struct{}

func (systemProcessTable) GetProcesses() ([]Process, error) {
	// Open procfs.
	fd, err := unix.Open("/proc", unix.O_DIRECTORY|unix.O_RDONLY, 0)
	if err != nil {
		return nil, util.StatusWrapWithCode(err, codes.Internal, "Failed to open /proc")
	}
	f := os.NewFile(uintptr(fd), ".")
	defer f.Close()

	// Obtain a list of all processes that are currently running.
	names, err := f.Readdirnames(-1)
	if err != nil {
		return nil, util.StatusWrapWithCode(err, codes.Internal, "Failed to obtain directory listing of /proc")
	}

	// Determine the time at which the system booted, by reading the
	// "btime" line of /proc/stat. This is needed below to convert the
	// start time of every process, which /proc/<pid>/stat reports in
	// clock ticks since boot, into an absolute wall-clock time.
	bootTime, err := getBootTime()
	if err != nil {
		return nil, err
	}

	var processes []Process
	for _, name := range names {
		// Filter out non-process entries (e.g., /proc/cmdline).
		pid, err := strconv.ParseInt(name, 10, 0)
		if err != nil {
			continue
		}

		// Stat the /proc/<pid> directory entry to obtain the user
		// ID of the process. The owner of this directory is the
		// user ID of the process.
		//
		// The directory inode's timestamps are deliberately not
		// used. The kernel stamps /proc/<pid> directory inodes with
		// the current time whenever it (re-)instantiates them,
		// which happens on the first lookup and again after the
		// dentry/inode caches have been evicted. That timestamp is
		// therefore unrelated to the process's actual start time
		// and must not be used as the creation time; see
		// getProcessStartTime below.
		var stat unix.Stat_t
		if err := unix.Fstatat(fd, name, &stat, unix.AT_SYMLINK_NOFOLLOW); os.IsNotExist(err) {
			continue
		} else if err != nil {
			return nil, util.StatusWrapfWithCode(err, codes.Internal, "Failed to stat process %d", pid)
		}

		// Obtain the process's real start time from
		// /proc/<pid>/stat. Processes may disappear between the
		// directory listing above and reading their stat file; any
		// failure to read or parse it is treated as "process no
		// longer exists", which is the safe outcome: it causes the
		// process to be skipped instead of being killed.
		startTime, err := getProcessStartTime(name, bootTime)
		if err != nil {
			continue
		}

		processes = append(processes, Process{
			ProcessID:    int(pid),
			UserID:       int(stat.Uid),
			CreationTime: startTime,
		})
	}
	return processes, nil
}

// getBootTime reads /proc/stat and returns the time at which the system
// booted, as reported by its "btime" line.
func getBootTime() (time.Time, error) {
	contents, err := os.ReadFile("/proc/stat")
	if err != nil {
		return time.Time{}, util.StatusWrapWithCode(err, codes.Internal, "Failed to read /proc/stat")
	}
	return parseBootTime(string(contents))
}

// parseBootTime parses the contents of /proc/stat, returning the boot
// time of the system as reported by its "btime" line.
func parseBootTime(statContents string) (time.Time, error) {
	for _, line := range strings.Split(statContents, "\n") {
		if !strings.HasPrefix(line, "btime ") {
			continue
		}
		seconds, err := strconv.ParseInt(line[len("btime "):], 10, 64)
		if err != nil {
			return time.Time{}, util.StatusWrapfWithCode(err, codes.Internal, "Failed to parse \"btime\" line of /proc/stat")
		}
		return time.Unix(seconds, 0), nil
	}
	return time.Time{}, status.Error(codes.Internal, "/proc/stat does not contain a \"btime\" line")
}

// getProcessStartTime reads /proc/<pid>/stat and returns the wall-clock
// time at which the process started. processDirectory is the name of
// the process's directory underneath /proc (i.e. the pid as a string).
func getProcessStartTime(processDirectory string, bootTime time.Time) (time.Time, error) {
	contents, err := os.ReadFile("/proc/" + processDirectory + "/stat")
	if err != nil {
		return time.Time{}, err
	}
	return parseProcessStartTime(string(contents), bootTime)
}

// parseProcessStartTime parses the contents of a /proc/<pid>/stat file
// and returns the wall-clock time at which the process started.
//
// The process's start time is given by field 22 ("starttime") of
// /proc/<pid>/stat, expressed in clock ticks since boot. This is the
// only reliable source of a process's start time on Linux; it is
// converted to an absolute wall-clock time by adding it to the boot
// time obtained from /proc/stat.
//
// The "comm" field (field 2) is enclosed in parentheses and may contain
// spaces and parentheses, so the file cannot simply be split on
// whitespace. Parsing therefore starts immediately after the closing
// parenthesis of "comm", which is the last parenthesis in the file.
func parseProcessStartTime(statContents string, bootTime time.Time) (time.Time, error) {
	rightParen := strings.LastIndexByte(statContents, ')')
	if rightParen < 0 {
		return time.Time{}, status.Error(codes.Internal, "Failed to parse /proc/<pid>/stat: missing closing parenthesis of \"comm\" field")
	}
	fields := strings.Fields(statContents[rightParen+1:])
	// Fields (1-indexed): 1=pid, 2=comm, 3=state, 4=ppid, ...,
	// 22=starttime. Having stripped pid and comm, fields[0]
	// corresponds with field 3 (state), so starttime (field 22) is at
	// index 22-3 = 19.
	const startTimeFieldIndex = 19
	if len(fields) <= startTimeFieldIndex {
		return time.Time{}, status.Error(codes.Internal, "Failed to parse /proc/<pid>/stat: insufficient number of fields")
	}
	startTimeTicks, err := strconv.ParseInt(fields[startTimeFieldIndex], 10, 64)
	if err != nil {
		return time.Time{}, util.StatusWrapfWithCode(err, codes.Internal, "Failed to parse \"starttime\" field of /proc/<pid>/stat")
	}
	return bootTime.Add(time.Duration(startTimeTicks) * time.Second / clockTicksPerSecond), nil
}

// SystemProcessTable corresponds with the process table of the locally
// running operating system. On this operating system the information is
// extracted from procfs.
var SystemProcessTable ProcessTable = systemProcessTable{}
