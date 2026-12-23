package runner

import (
	"bytes"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/buildbarn/bb-remote-execution/pkg/proto/resourceusage"

	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/types/known/durationpb"
)

// processClockTick is the unit of CPU times in /proc/<pid>/stat. The Linux
// kernel always exposes these in hundredths of a second to userspace.
const processClockTick = time.Second / 100

type persistentWorkerProcessStat struct {
	processGroupID  int64
	parentProcessID int64
	minorFaults     int64
	majorFaults     int64
	userTime        int64
	systemTime      int64
}

// parsePersistentWorkerProcessStat extracts the process group ID, page
// faults and CPU times from the contents of /proc/<pid>/stat. The latter two
// include the process's threads and any child processes that it has waited
// for.
func parsePersistentWorkerProcessStat(contents []byte) (*persistentWorkerProcessStat, error) {
	// The second field is the name of the executable, which may contain
	// spaces and parentheses. Skip past it.
	nameEnd := bytes.LastIndexByte(contents, ')')
	if nameEnd < 0 {
		return nil, fmt.Errorf("missing executable name")
	}
	fields := strings.Fields(string(contents[nameEnd+1:]))
	get := func(indices ...int) (total int64, err error) {
		for _, index := range indices {
			// Fields are numbered from one in proc_pid_stat(5),
			// and the first two have been skipped.
			if index-3 >= len(fields) {
				return 0, fmt.Errorf("missing field %d", index)
			}
			value, err := strconv.ParseInt(fields[index-3], 10, 64)
			if err != nil {
				return 0, fmt.Errorf("invalid field %d: %w", index, err)
			}
			total += value
		}
		return total, nil
	}
	var stat persistentWorkerProcessStat
	for _, field := range []struct {
		destination *int64
		indices     []int
	}{
		{&stat.processGroupID, []int{5}},
		{&stat.parentProcessID, []int{4}},
		{&stat.minorFaults, []int{10, 11}},
		{&stat.majorFaults, []int{12, 13}},
		{&stat.userTime, []int{14, 16}},
		{&stat.systemTime, []int{15, 17}},
	} {
		value, err := get(field.indices...)
		if err != nil {
			return nil, err
		}
		*field.destination = value
	}
	return &stat, nil
}

// readAllProcessStats reads the stats of all processes in /proc, keyed by
// process ID. Processes that can't be read (e.g., because they exited) are
// omitted.
func readAllProcessStats() map[int]*persistentWorkerProcessStat {
	proc, err := os.Open("/proc")
	if err != nil {
		return nil
	}
	names, err := proc.Readdirnames(-1)
	proc.Close()
	if err != nil {
		return nil
	}
	allProcesses := map[int]*persistentWorkerProcessStat{}
	for _, name := range names {
		processID, err := strconv.Atoi(name)
		if err != nil {
			continue
		}
		// Ignore processes that can't be read, as they may exit at any
		// point in time.
		contents, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", processID))
		if err != nil {
			continue
		}
		if stat, err := parsePersistentWorkerProcessStat(contents); err == nil {
			allProcesses[processID] = stat
		}
	}
	return allProcesses
}

// findPersistentWorkerProcesses returns the stats of all processes that
// belong to a persistent worker, keyed by process ID. Workers run in a
// process group of their own, whose ID is equal to the process ID of the
// worker. The other processes are children that it has started (e.g., the
// JVM that is started by a wrapper script).
//
// Processes are matched in two ways. Processes that stay in the worker's
// process group are matched by their process group ID. Processes that
// leave the group (e.g., by calling setsid() or setpgid(), as daemonizing
// helper processes do) are matched by walking the parent process ID
// lineage, so that their resource usage is still accounted for and they
// are still killed during cleanup.
func findPersistentWorkerProcesses(allProcesses map[int]*persistentWorkerProcessStat, processGroupID int) map[int]*persistentWorkerProcessStat {
	// Build a parent-to-children mapping for efficient lineage walking.
	childrenOf := map[int][]int{}
	for processID, stat := range allProcesses {
		childrenOf[int(stat.parentProcessID)] = append(childrenOf[int(stat.parentProcessID)], processID)
	}

	processes := map[int]*persistentWorkerProcessStat{}
	var queue []int
	// Seed with processes in the worker's process group. This includes
	// the worker itself and children that stayed in the group, even if
	// their parent already exited and they were reparented to init.
	for processID, stat := range allProcesses {
		if stat.processGroupID == int64(processGroupID) {
			processes[processID] = stat
			queue = append(queue, processID)
		}
	}
	// Expand to include descendants that left the group. Their parent
	// must be a process that is already in the set, which means they
	// are descendants of the worker that escaped via setsid()/setpgid().
	for len(queue) > 0 {
		parentID := queue[0]
		queue = queue[1:]
		for _, childID := range childrenOf[parentID] {
			if _, ok := processes[childID]; !ok {
				processes[childID] = allProcesses[childID]
				queue = append(queue, childID)
			}
		}
	}
	return processes
}

// readPersistentWorkerProcessGroup returns the state of all processes of a
// persistent worker, keyed by process ID. Workers run in a process group of
// their own, whose ID is equal to the process ID of the worker. The other
// processes are children that it has started (e.g., the JVM that is started
// by a wrapper script). Processes that left the group via setsid()/
// setpgid() are found by walking the parent process ID lineage.
func readPersistentWorkerProcessGroup(processGroupID int) (map[int]*persistentWorkerProcessStat, error) {
	allProcesses := readAllProcessStats()
	if allProcesses == nil {
		return nil, fmt.Errorf("failed to read /proc")
	}
	processes := findPersistentWorkerProcesses(allProcesses, processGroupID)
	if len(processes) == 0 {
		return nil, fmt.Errorf("no processes found in process group %d", processGroupID)
	}
	return processes, nil
}

// readProcessStatusSizes obtains fields of /proc/<pid>/status containing
// amounts of memory, in bytes.
func readProcessStatusSizes(processID int) map[string]int64 {
	contents, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", processID))
	if err != nil {
		return nil
	}
	sizes := map[string]int64{}
	for line := range strings.Lines(string(contents)) {
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		if value, ok = strings.CutSuffix(strings.TrimSpace(value), " kB"); !ok {
			continue
		}
		if kibibytes, err := strconv.ParseInt(value, 10, 64); err == nil {
			sizes[name] = kibibytes * 1024
		}
	}
	return sizes
}

func sumPersistentWorkerProcessStats(processes map[int]*persistentWorkerProcessStat) persistentWorkerProcessStat {
	var total persistentWorkerProcessStat
	for _, stat := range processes {
		total.minorFaults += stat.minorFaults
		total.majorFaults += stat.majorFaults
		total.userTime += stat.userTime
		total.systemTime += stat.systemTime
	}
	return total
}

// getUnreclaimableMemorySizeBytes returns how much memory would become
// available by terminating a process, using the fields returned by
// readProcessStatusSizes(). Memory that is backed by files is excluded, as
// the kernel can reclaim it while the process is running.
func getUnreclaimableMemorySizeBytes(sizes map[string]int64) int64 {
	if anonymous, ok := sizes["RssAnon"]; ok {
		return anonymous + sizes["RssShmem"]
	}
	// Not all implementations of /proc provide a breakdown.
	return sizes["VmRSS"]
}

// measurePersistentWorkerResourceUsage starts measuring the resources used
// by a persistent worker process and its children. The function that is
// returned yields the usage since the call, and the amount of memory that is
// in use at that point. The former is nil and the latter is zero if it could
// not be determined. Because a worker handles a single request at a time,
// the usage is that of one request.
func measurePersistentWorkerResourceUsage(processID int) func() (*resourceusage.POSIXResourceUsage, int64) {
	processesBefore, err := readPersistentWorkerProcessGroup(processID)
	if err != nil {
		return func() (*resourceusage.POSIXResourceUsage, int64) { return nil, 0 }
	}
	// Writing 5 resets the peak resident set size, so that it doesn't
	// include previous requests. See proc_pid_clear_refs(5).
	peakResetFailed := map[int]struct{}{}
	for processID := range processesBefore {
		if os.WriteFile(fmt.Sprintf("/proc/%d/clear_refs", processID), []byte("5"), 0) != nil {
			peakResetFailed[processID] = struct{}{}
		}
	}
	return func() (*resourceusage.POSIXResourceUsage, int64) {
		processesAfter, err := readPersistentWorkerProcessGroup(processID)
		if err != nil {
			return nil, 0
		}
		// Usage of children that exit is added to that of their
		// parent. It is only lost if the parent exited first.
		before := sumPersistentWorkerProcessStats(processesBefore)
		after := sumPersistentWorkerProcessStats(processesAfter)
		usage := &resourceusage.POSIXResourceUsage{
			UserTime:     durationpb.New(time.Duration(max(0, after.userTime-before.userTime)) * processClockTick),
			SystemTime:   durationpb.New(time.Duration(max(0, after.systemTime-before.systemTime)) * processClockTick),
			PageReclaims: max(0, after.minorFaults-before.minorFaults),
			PageFaults:   max(0, after.majorFaults-before.majorFaults),
		}
		var memorySizeBytes int64
		for processID := range processesAfter {
			sizes := readProcessStatusSizes(processID)
			memorySizeBytes += getUnreclaimableMemorySizeBytes(sizes)
			if _, ok := peakResetFailed[processID]; !ok {
				// Report the size of the largest process, as is
				// the case for the resource usage of ordinary
				// actions.
				usage.MaximumResidentSetSize = max(usage.MaximumResidentSetSize, sizes["VmHWM"])
			}
		}
		return usage, memorySizeBytes
	}
}

// killPersistentWorkerDescendants sends SIGKILL to processes that are
// descendants of the worker but have left its process group (e.g., by
// calling setsid() or setpgid()). It is called before the process group
// is killed, so that the worker's process tree is still intact and
// descendants can be found by their parent process IDs.
func killPersistentWorkerDescendants(processID int) {
	allProcesses := readAllProcessStats()
	if allProcesses == nil {
		return
	}
	processes := findPersistentWorkerProcesses(allProcesses, processID)
	for pid, stat := range processes {
		// Skip processes in the worker's process group, as they are
		// killed by the group kill.
		if stat.processGroupID == int64(processID) {
			continue
		}
		unix.Kill(pid, unix.SIGKILL)
	}
}

// persistentWorkerHasRunningDescendants returns whether any processes that
// are descendants of the worker but have left its process group are still
// running. It is used by waitForPersistentWorkerChildren to also wait for
// escaped descendants to be reaped, not just the process group.
func persistentWorkerHasRunningDescendants(processID int) bool {
	allProcesses := readAllProcessStats()
	if allProcesses == nil {
		return false
	}
	processes := findPersistentWorkerProcesses(allProcesses, processID)
	for pid, stat := range processes {
		if stat.processGroupID == int64(processID) {
			continue
		}
		if unix.Kill(pid, 0) == nil {
			return true
		}
	}
	return false
}
