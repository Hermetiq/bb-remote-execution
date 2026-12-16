//go:build linux || darwin
// +build linux darwin

package configuration

import (
	"testing"
	"time"

	pb "github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/filesystem/virtual"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// TestNFSv4MountExpose_LeaseTimeValidation verifies that
// (*nfsv4Mount).Expose rejects non-positive enforced and announced
// lease times with codes.InvalidArgument at startup, instead of letting
// them reach the NFSv4 servers where the eviction logic would destroy
// all client state between requests.
//
// The lease-time validation runs before any OS-specific mount logic or
// directory access, so the failure path does not require a real root
// directory or termination group; they may safely be nil.
func TestNFSv4MountExpose_LeaseTimeValidation(t *testing.T) {
	for _, tc := range []struct {
		description string
		enforced    *durationpb.Duration
		announced   *durationpb.Duration
		wantCode    codes.Code
		wantMessage string
	}{
		{
			// The bug: a zero enforced lease time makes
			// minimumLastSeen == now, so every subsequent
			// request evicts all client state.
			description: "zero enforced lease time",
			enforced:    durationpb.New(0),
			announced:   durationpb.New(60 * time.Second),
			wantCode:    codes.InvalidArgument,
			wantMessage: "Enforced lease time must be greater than zero",
		},
		{
			// A negative enforced lease time puts
			// minimumLastSeen in the future, evicting even
			// more aggressively.
			description: "negative enforced lease time",
			enforced:    durationpb.New(-5 * time.Second),
			announced:   durationpb.New(60 * time.Second),
			wantCode:    codes.InvalidArgument,
			wantMessage: "Enforced lease time must be greater than zero",
		},
		{
			// A zero announced lease time misinforms clients
			// about the renewal interval and (when negative)
			// wraps to a huge value in NfsLease4.
			description: "zero announced lease time",
			enforced:    durationpb.New(120 * time.Second),
			announced:   durationpb.New(0),
			wantCode:    codes.InvalidArgument,
			wantMessage: "Announced lease time must be at least one second",
		},
		{
			// Lease times are announced in whole seconds,
			// meaning that this would be announced as zero.
			description: "subsecond announced lease time",
			enforced:    durationpb.New(120 * time.Second),
			announced:   durationpb.New(999 * time.Millisecond),
			wantCode:    codes.InvalidArgument,
			wantMessage: "Announced lease time must be at least one second",
		},
		{
			description: "negative announced lease time",
			enforced:    durationpb.New(120 * time.Second),
			announced:   durationpb.New(-1 * time.Second),
			wantCode:    codes.InvalidArgument,
			wantMessage: "Announced lease time must be at least one second",
		},
		{
			// Regression: an unset (nil) enforced lease time
			// must still be rejected by CheckValid(), not
			// swallowed by the new non-positive check.
			description: "nil enforced lease time",
			enforced:    nil,
			announced:   durationpb.New(60 * time.Second),
			wantCode:    codes.Unknown,
			wantMessage: "Invalid enforced lease time",
		},
		{
			// Regression: a malformed (sign-mismatched)
			// enforced lease time must be rejected by
			// CheckValid().
			description: "malformed enforced lease time",
			enforced:    &durationpb.Duration{Seconds: 1, Nanos: -1},
			announced:   durationpb.New(60 * time.Second),
			wantCode:    codes.Unknown,
			wantMessage: "Invalid enforced lease time",
		},
		{
			// Regression: an unset (nil) announced lease time
			// must still be rejected by CheckValid().
			description: "nil announced lease time",
			enforced:    durationpb.New(120 * time.Second),
			announced:   nil,
			wantCode:    codes.Unknown,
			wantMessage: "Invalid announced lease time",
		},
	} {
		t.Run(tc.description, func(t *testing.T) {
			m := &nfsv4Mount{
				configuration: &pb.NFSv4MountConfiguration{
					EnforcedLeaseTime:  tc.enforced,
					AnnouncedLeaseTime: tc.announced,
				},
			}
			err := m.Expose(nil, nil)
			require.Error(t, err, "Expose must fail")
			require.Equal(t, tc.wantCode, status.Code(err), "unexpected gRPC status code")
			require.ErrorContains(t, err, tc.wantMessage)
		})
	}
}

// TestNFSv4MountExpose_PositiveLeaseTimePassesValidation confirms that
// sane, positive enforced and announced lease times are not rejected by
// the lease-time validation. With both durations valid and a
// system_authentication block whose JMESPath expression is unset,
// Expose proceeds past the lease-time checks and fails while compiling
// the system authentication expression, before any directory access or
// mount(2) syscall occurs. Asserting that the failure comes from the
// system authentication step (and mentions no lease time) proves the new
// validation does not over-reject positive durations.
func TestNFSv4MountExpose_PositiveLeaseTimePassesValidation(t *testing.T) {
	m := &nfsv4Mount{
		configuration: &pb.NFSv4MountConfiguration{
			EnforcedLeaseTime:    durationpb.New(120 * time.Second),
			AnnouncedLeaseTime:   durationpb.New(60 * time.Second),
			SystemAuthentication: &pb.RPCv2SystemAuthenticationConfiguration{},
		},
	}
	err := m.Expose(nil, nil)
	require.Error(t, err, "Expose must fail on the invalid system authentication configuration")
	require.NotContains(t, err.Error(), "lease time", "positive lease times must not be rejected by lease-time validation")
	require.ErrorContains(t, err, "Failed to compile system authentication metadata JMESPath expression")
}
