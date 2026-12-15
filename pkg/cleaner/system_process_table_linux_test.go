//go:build linux
// +build linux

package cleaner

import (
	"fmt"
	"testing"
	"time"

	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGetProcessStartTime(t *testing.T) {
	t.Run("SimpleComm", func(t *testing.T) {
		stat := []byte("1 (init) S 0 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 1000")
		startTime, err := getProcessStartTime(stat)
		require.NoError(t, err)
		require.Equal(t, 1000*time.Second/time.Duration(clockTicksPerSecond), startTime)
	})

	t.Run("CommWithSpaces", func(t *testing.T) {
		stat := []byte("1234 (my long process name) S 0 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 5555 0")
		startTime, err := getProcessStartTime(stat)
		require.NoError(t, err)
		require.Equal(t, 5555*time.Second/time.Duration(clockTicksPerSecond), startTime)
	})

	t.Run("CommWithParentheses", func(t *testing.T) {
		stat := []byte("1234 (a (b) R 1 2 3) S 0 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 7777 0")
		startTime, err := getProcessStartTime(stat)
		require.NoError(t, err)
		require.Equal(t, 7777*time.Second/time.Duration(clockTicksPerSecond), startTime)
	})

	t.Run("ZeroStartTime", func(t *testing.T) {
		stat := []byte("1 (init) S 0 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 0 0")
		startTime, err := getProcessStartTime(stat)
		require.NoError(t, err)
		require.Equal(t, time.Duration(0), startTime)
	})

	t.Run("MultiYearUptimeNoOverflow", func(t *testing.T) {
		// At 100 Hz, multiplying ticks directly by time.Second would
		// overflow int64 nanoseconds after ~2.92 years of uptime.
		const wholeSeconds = 10 * 365 * 24 * 3600
		const remainderTicks = 37
		ticks := uint64(wholeSeconds)*clockTicksPerSecond + remainderTicks
		stat := []byte(fmt.Sprintf("2793 (cat) R 1152 2793 2793 0 -1 4194304 236 92 2 1 0 0 0 0 20 0 1 0 %d 3358720 286", ticks))
		startTime, err := getProcessStartTime(stat)
		require.NoError(t, err)
		expected := time.Duration(wholeSeconds)*time.Second +
			time.Duration(remainderTicks%clockTicksPerSecond)*time.Second/time.Duration(clockTicksPerSecond)
		require.Equal(t, expected, startTime)
	})

	t.Run("MissingClosingParenthesis", func(t *testing.T) {
		_, err := getProcessStartTime([]byte("1 (init S 0 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 1000"))
		testutil.RequireEqualStatus(t,
			status.Error(codes.Internal, "Executable name is not terminated"),
			err)
	})

	t.Run("TooFewFields", func(t *testing.T) {
		_, err := getProcessStartTime([]byte("1 (init) S 0 1 1 0 -1 0 0 0 0"))
		testutil.RequireEqualStatus(t,
			status.Error(codes.Internal, "Expected at least 20 fields after the executable name, while only 10 are present"),
			err)
	})

	t.Run("NonNumericStartTime", func(t *testing.T) {
		_, err := getProcessStartTime([]byte("1 (init) S 0 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 not_a_number 0"))
		testutil.RequireEqualStatus(t,
			status.Error(codes.Internal, "Invalid start time: strconv.ParseUint: parsing \"not_a_number\": invalid syntax"),
			err)
	})
}
