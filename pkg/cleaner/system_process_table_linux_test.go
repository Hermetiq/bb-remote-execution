//go:build linux
// +build linux

package cleaner

import (
	"testing"
	"time"

	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestParseBootTime(t *testing.T) {
	t.Run("Success", func(t *testing.T) {
		// The "btime" line may be preceded and followed by other
		// lines, as in a real /proc/stat file.
		statContents := "cpu  2255 34 2290 335862\n" +
			"cpu0 1132 17 1145 167876\n" +
			"intr 1149305\n" +
			"ctxt 1970743\n" +
			"btime 1617235200\n" +
			"processes 2800\n" +
			"procs_running 1\n" +
			"procs_blocked 0\n"
		bootTime, err := parseBootTime(statContents)
		require.NoError(t, err)
		require.Equal(t, time.Unix(1617235200, 0), bootTime)
	})

	t.Run("MissingBtimeLine", func(t *testing.T) {
		_, err := parseBootTime("cpu  1 2 3 4\nintr 5\n")
		testutil.RequireEqualStatus(t,
			status.Error(codes.Internal, "/proc/stat does not contain a \"btime\" line"),
			err)
	})

	t.Run("MalformedBtimeValue", func(t *testing.T) {
		_, err := parseBootTime("btime not_a_number\n")
		testutil.RequireEqualStatus(t,
			status.Error(codes.Internal, "Failed to parse \"btime\" line of /proc/stat: strconv.ParseInt: parsing \"not_a_number\": invalid syntax"),
			err)
	})

	t.Run("EmptyContent", func(t *testing.T) {
		_, err := parseBootTime("")
		testutil.RequireEqualStatus(t,
			status.Error(codes.Internal, "/proc/stat does not contain a \"btime\" line"),
			err)
	})
}

func TestParseProcessStartTime(t *testing.T) {
	bootTime := time.Unix(100, 0)

	t.Run("SimpleComm", func(t *testing.T) {
		// Field 22 (starttime) is 1000 ticks. With a 100 Hz clock
		// that is 10 seconds, so the process started 10 seconds
		// after the system booted.
		statContents := "1 (init) S 0 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 1000"
		startTime, err := parseProcessStartTime(statContents, bootTime)
		require.NoError(t, err)
		require.Equal(t, time.Unix(110, 0), startTime)
	})

	t.Run("CommWithSpaces", func(t *testing.T) {
		// The "comm" field may contain spaces. Splitting on
		// whitespace naively would shift every subsequent field,
		// causing the wrong value (or a parse error) for starttime.
		statContents := "1234 (my long process name) S 0 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 5555 0"
		startTime, err := parseProcessStartTime(statContents, bootTime)
		require.NoError(t, err)
		require.Equal(t, bootTime.Add(5555*time.Second/clockTicksPerSecond), startTime)
	})

	t.Run("CommWithParentheses", func(t *testing.T) {
		// The "comm" field may contain parentheses. The closing
		// parenthesis of "comm" is always the last one in the file,
		// which is what the parser uses.
		statContents := "1234 (a (b) c) S 0 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 7777 0"
		startTime, err := parseProcessStartTime(statContents, bootTime)
		require.NoError(t, err)
		require.Equal(t, bootTime.Add(7777*time.Second/clockTicksPerSecond), startTime)
	})

	t.Run("ZeroStartTime", func(t *testing.T) {
		// A process that started at the exact moment the system
		// booted (e.g. the init process, pid 1) reports a starttime
		// of 0.
		statContents := "1 (init) S 0 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 0 0"
		startTime, err := parseProcessStartTime(statContents, bootTime)
		require.NoError(t, err)
		require.Equal(t, bootTime, startTime)
	})

	t.Run("RealisticStatFile", func(t *testing.T) {
		// A capture of a real /proc/<pid>/stat file for a "cat"
		// process. It contains many fields after starttime, which
		// must not affect parsing. starttime is 42551 ticks.
		statContents := "2793 (cat) R 1152 2793 2793 0 -1 4194304 236 92 2 1 0 0 0 0 20 0 1 0 42551 3358720 286 18446744073709551615 1 1 0 0 0 0 0 0 0 0 0 0 17 0 0 0"
		startTime, err := parseProcessStartTime(statContents, bootTime)
		require.NoError(t, err)
		require.Equal(t, bootTime.Add(42551*time.Second/clockTicksPerSecond), startTime)
	})

	t.Run("MissingClosingParenthesis", func(t *testing.T) {
		_, err := parseProcessStartTime("1 init S 0 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 1000", bootTime)
		testutil.RequireEqualStatus(t,
			status.Error(codes.Internal, "Failed to parse /proc/<pid>/stat: missing closing parenthesis of \"comm\" field"),
			err)
	})

	t.Run("TooFewFields", func(t *testing.T) {
		// A truncated /proc/<pid>/stat that does not contain enough
		// fields to reach starttime. A real file never looks like
		// this for a live process, but the parser must not panic or
		// return a bogus time.
		_, err := parseProcessStartTime("1 (init) S 0 1 1 0 -1 0 0 0 0", bootTime)
		testutil.RequireEqualStatus(t,
			status.Error(codes.Internal, "Failed to parse /proc/<pid>/stat: insufficient number of fields"),
			err)
	})

	t.Run("NonNumericStartTime", func(t *testing.T) {
		statContents := "1 (init) S 0 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 not_a_number 0"
		_, err := parseProcessStartTime(statContents, bootTime)
		testutil.RequireEqualStatus(t,
			status.Error(codes.Internal, "Failed to parse \"starttime\" field of /proc/<pid>/stat: strconv.ParseInt: parsing \"not_a_number\": invalid syntax"),
			err)
	})
}
