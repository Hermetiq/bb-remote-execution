//go:build darwin || freebsd || linux

package pool_test

import (
	"math"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/filesystem"
	"github.com/buildbarn/bb-storage/pkg/proto/configuration/blockdevice"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestNewFilePoolFromConfigurationBlockDeviceTooLarge verifies that a
// block-device-backed file pool that has more sectors than can be
// addressed by a uint32 is rejected with a configuration error, rather
// than crashing the worker with a nil-pointer dereference.
//
// This is a regression test for a bug where the oversized-device guard
// called util.StatusWrapf() with an error that is guaranteed to be nil
// on that branch, triggering a panic inside bb-storage's StatusWrap
// instead of returning a diagnostic error.
//
// Reaching the guard requires creating a backing file that exceeds
// math.MaxUint32 sectors. With the typical 4096-byte sector size this
// corresponds to a file larger than 16 TiB, which not every filesystem
// supports (e.g. ext4's maximum file size is one byte short of 16 TiB).
// The test is skipped when the underlying filesystem cannot hold such a
// file, so it only executes on filesystems such as XFS.
func TestNewFilePoolFromConfigurationBlockDeviceTooLarge(t *testing.T) {
	path := filepath.Join(t.TempDir(), "blockdevice")

	// Determine the sector size that NewBlockDeviceFromFile would use
	// for a file in this directory: the maximum of the filesystem's
	// block size and the system's page size. This mirrors the logic
	// in bb-storage's new_block_device_from_file_unix.go, ensuring
	// the computed size actually exceeds math.MaxUint32 sectors.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o666)
	require.NoError(t, err)
	var st syscall.Stat_t
	require.NoError(t, syscall.Fstat(int(f.Fd()), &st))
	sectorSizeBytes := max(int(st.Blksize), syscall.Getpagesize())
	sizeBytes := int64(sectorSizeBytes) * (int64(math.MaxUint32) + 1)

	// The filesystem must be capable of holding a sparse file this
	// large; otherwise the guard is unreachable through the file
	// source and creation fails earlier with "Failed to create
	// block device".
	if err := f.Truncate(sizeBytes); err != nil {
		t.Skipf("Filesystem cannot create a sparse file of %d bytes; cannot exercise oversized-device guard: %v", sizeBytes, err)
	}
	require.NoError(t, f.Close())

	filePool, err := pool.NewFilePoolFromConfiguration(&filesystem.FilePoolConfiguration{
		Backend: &filesystem.FilePoolConfiguration_BlockDevice{
			BlockDevice: &blockdevice.Configuration{
				Source: &blockdevice.Configuration_File{
					File: &blockdevice.FileConfiguration{
						Path:      path,
						SizeBytes: sizeBytes,
					},
				},
			},
		},
	})
	require.Error(t, err)
	require.Nil(t, filePool)
	if status.Code(err) != codes.InvalidArgument {
		// The oversized file was created, but memory mapping it
		// failed (e.g. insufficient virtual address space).
		t.Skipf("Environment could not reach the oversized-device guard (likely failed to memory map %d bytes): %v", sizeBytes, err)
	}
	require.Contains(t, status.Convert(err).Message(), "Block device has")
	require.Contains(t, status.Convert(err).Message(), "sectors, while only")
}
