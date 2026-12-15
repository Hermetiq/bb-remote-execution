package runner

import (
	"bytes"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/buildbarn/bb-remote-execution/pkg/proto/resourceusage"

	"google.golang.org/protobuf/types/known/durationpb"
)

// processClockTick is the unit of CPU times in /proc/<pid>/stat. The Linux
// kernel always exposes these in hundredths of a second to userspace.
const processClockTick = time.Second / 100

type persistentWorkerProcessStat struct {
	minorFaults int64
	majorFaults int64
	userTime    int64
	systemTime  int64
}

// parsePersistentWorkerProcessStat extracts page faults and CPU times from
// the contents of /proc/<pid>/stat. These include the process's threads and
// any child processes that it has waited for.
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

func readPersistentWorkerProcessStat(processID int) (*persistentWorkerProcessStat, error) {
	contents, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", processID))
	if err != nil {
		return nil, err
	}
	return parsePersistentWorkerProcessStat(contents)
}

// readPeakResidentSetSize obtains the peak resident set size of a process
// in bytes since it was last reset.
func readPeakResidentSetSize(processID int) (int64, bool) {
	contents, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", processID))
	if err != nil {
		return 0, false
	}
	for line := range strings.Lines(string(contents)) {
		if value, ok := strings.CutPrefix(line, "VmHWM:"); ok {
			kibibytes, err := strconv.ParseInt(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(value), "kB")), 10, 64)
			return kibibytes * 1024, err == nil
		}
	}
	return 0, false
}

// measurePersistentWorkerResourceUsage starts measuring the resources used
// by a persistent worker process. The function that is returned yields the
// usage since the call, or nil if it could not be determined. Because a
// process handles a single request at a time, this is the usage of one
// request.
func measurePersistentWorkerResourceUsage(processID int) func() *resourceusage.POSIXResourceUsage {
	before, err := readPersistentWorkerProcessStat(processID)
	if err != nil {
		return func() *resourceusage.POSIXResourceUsage { return nil }
	}
	// Writing 5 resets the peak resident set size, so that it doesn't
	// include previous requests. See proc_pid_clear_refs(5).
	peakReset := os.WriteFile(fmt.Sprintf("/proc/%d/clear_refs", processID), []byte("5"), 0) == nil
	return func() *resourceusage.POSIXResourceUsage {
		after, err := readPersistentWorkerProcessStat(processID)
		if err != nil {
			return nil
		}
		usage := &resourceusage.POSIXResourceUsage{
			UserTime:     durationpb.New(time.Duration(after.userTime-before.userTime) * processClockTick),
			SystemTime:   durationpb.New(time.Duration(after.systemTime-before.systemTime) * processClockTick),
			PageReclaims: after.minorFaults - before.minorFaults,
			PageFaults:   after.majorFaults - before.majorFaults,
		}
		if peakReset {
			if peak, ok := readPeakResidentSetSize(processID); ok {
				usage.MaximumResidentSetSize = peak
			}
		}
		return usage
	}
}
