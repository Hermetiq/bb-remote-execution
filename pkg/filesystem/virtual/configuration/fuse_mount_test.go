//go:build freebsd || linux
// +build freebsd linux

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

// TestFUSEMountExpose_ValidityDurationValidation verifies that
// (*fuseMount).Expose rejects non-positive directory entry and inode
// attribute validity durations with codes.InvalidArgument at startup,
// instead of letting them reach NewDefaultAttributesInjectingRawFileSystem
// where they would be cast to unsigned FUSE protocol fields and wrap to
// astronomically large values (causing the kernel to cache directory
// entries and inode attributes for an effectively unbounded amount of
// time).
//
// The validity-duration validation runs before any OS-specific mount
// logic or directory access, so the failure path does not require a
// real root directory or termination group; they may safely be nil.
func TestFUSEMountExpose_ValidityDurationValidation(t *testing.T) {
	for _, tc := range []struct {
		description string
		entry       *durationpb.Duration
		attr        *durationpb.Duration
		wantCode    codes.Code
		wantMessage string
	}{
		{
			// The bug: a zero directory entry validity is
			// indistinguishable from "unset" after conversion
			// to time.Duration, but was explicitly set in the
			// configuration. More critically, a negative value
			// wraps to a huge unsigned value.
			description: "zero directory entry validity",
			entry:       durationpb.New(0),
			attr:        durationpb.New(300 * time.Second),
			wantCode:    codes.InvalidArgument,
			wantMessage: "Directory entry validity must be greater than zero",
		},
		{
			// A negative directory entry validity wraps to
			// ~1.8e19 seconds when cast to uint64, which the
			// kernel clamps to an effectively eternal cache.
			description: "negative directory entry validity",
			entry:       durationpb.New(-300 * time.Second),
			attr:        durationpb.New(300 * time.Second),
			wantCode:    codes.InvalidArgument,
			wantMessage: "Directory entry validity must be greater than zero",
		},
		{
			// Same bug for inode attribute validity: a zero
			// value should be rejected.
			description: "zero inode attribute validity",
			entry:       durationpb.New(300 * time.Second),
			attr:        durationpb.New(0),
			wantCode:    codes.InvalidArgument,
			wantMessage: "Inode attribute validity must be greater than zero",
		},
		{
			// A negative inode attribute validity wraps to a
			// huge unsigned value in the AttrOut fields.
			description: "negative inode attribute validity",
			entry:       durationpb.New(300 * time.Second),
			attr:        durationpb.New(-300 * time.Second),
			wantCode:    codes.InvalidArgument,
			wantMessage: "Inode attribute validity must be greater than zero",
		},
		{
			// Regression: a malformed (sign-mismatched)
			// directory entry validity must be rejected by
			// CheckValid(), and the wrapped error must be
			// returned (not discarded as before the fix).
			description: "malformed directory entry validity",
			entry:       &durationpb.Duration{Seconds: 1, Nanos: -1},
			attr:        durationpb.New(300 * time.Second),
			wantCode:    codes.Unknown,
			wantMessage: "Failed to parse directory entry validity",
		},
		{
			// Regression: a malformed inode attribute
			// validity must be rejected by CheckValid(), with
			// the error returned rather than discarded.
			description: "malformed inode attribute validity",
			entry:       durationpb.New(300 * time.Second),
			attr:        &durationpb.Duration{Seconds: 1, Nanos: -1},
			wantCode:    codes.Unknown,
			wantMessage: "Failed to parse inode attribute validity",
		},
	} {
		t.Run(tc.description, func(t *testing.T) {
			m := &fuseMount{
				configuration: &pb.FUSEMountConfiguration{
					DirectoryEntryValidity: tc.entry,
					InodeAttributeValidity: tc.attr,
				},
			}
			err := m.Expose(nil, nil)
			require.Error(t, err, "Expose must fail")
			require.Equal(t, tc.wantCode, status.Code(err), "unexpected gRPC status code")
			require.ErrorContains(t, err, tc.wantMessage)
		})
	}
}

// TestFUSEMountExpose_PositiveValidityPassesValidation confirms that
// sane, positive directory entry and inode attribute validity durations
// are not rejected by the validity-duration validation. With both
// durations valid and an invalid mount method, Expose proceeds past the
// validity-duration checks and fails at the mount method switch. The
// switch runs before go_fuse.NewServer(), so no real mount path or
// FUSE device is required.
func TestFUSEMountExpose_PositiveValidityPassesValidation(t *testing.T) {
	m := &fuseMount{
		configuration: &pb.FUSEMountConfiguration{
			DirectoryEntryValidity: durationpb.New(300 * time.Second),
			InodeAttributeValidity: durationpb.New(300 * time.Second),
			MountMethod:            pb.FUSEMountConfiguration_MountMethod(999),
		},
	}
	err := m.Expose(nil, nil)
	require.Error(t, err, "Expose must fail on the invalid mount method")
	require.NotContains(t, err.Error(), "validity", "positive validity durations must not be rejected by validity-duration validation")
	require.ErrorContains(t, err, "Invalid mount method")
}

// TestFUSEMountExpose_NilValidityPassesValidation confirms that unset
// (nil) validity durations are accepted, as they mean "the kernel is
// not permitted to cache this data at all" per the proto documentation.
// With both durations nil and an invalid mount method, Expose proceeds
// past the validity-duration checks and fails at the mount method switch.
func TestFUSEMountExpose_NilValidityPassesValidation(t *testing.T) {
	m := &fuseMount{
		configuration: &pb.FUSEMountConfiguration{
			MountMethod: pb.FUSEMountConfiguration_MountMethod(999),
		},
	}
	err := m.Expose(nil, nil)
	require.Error(t, err, "Expose must fail on the invalid mount method")
	require.NotContains(t, err.Error(), "validity", "nil validity durations must not be rejected by validity-duration validation")
	require.ErrorContains(t, err, "Invalid mount method")
}
