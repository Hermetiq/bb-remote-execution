package pool_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/filesystem"
	"github.com/buildbarn/bb-storage/pkg/proto/configuration/blockdevice"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNewFilePoolFromConfigurationNil(t *testing.T) {
	// No configuration provided: an empty file pool should be
	// returned, as it is valid to run a worker without a file pool.
	filePool, err := pool.NewFilePoolFromConfiguration(nil)
	require.NoError(t, err)
	require.Equal(t, pool.EmptyFilePool, filePool)
}

func TestNewFilePoolFromConfigurationNoBackend(t *testing.T) {
	// A configuration without a supported backend should be rejected.
	filePool, err := pool.NewFilePoolFromConfiguration(&filesystem.FilePoolConfiguration{})
	require.Equal(t, status.Error(codes.InvalidArgument, "Configuration did not contain a supported file pool backend"), err)
	require.Nil(t, filePool)
}

func TestNewFilePoolFromConfigurationBlockDevice(t *testing.T) {
	// A block-device-backed file pool pointing at a regular file
	// should be created successfully.
	//
	// File pools can't be closed, meaning the file remains in use until
	// the test process exits. Windows doesn't permit removing such files,
	// which would cause t.TempDir() to fail the test.
	directory, err := os.MkdirTemp("", "blockdevice")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(directory) })
	path := filepath.Join(directory, "blockdevice")
	filePool, err := pool.NewFilePoolFromConfiguration(&filesystem.FilePoolConfiguration{
		Backend: &filesystem.FilePoolConfiguration_BlockDevice{
			BlockDevice: &blockdevice.Configuration{
				Source: &blockdevice.Configuration_File{
					File: &blockdevice.FileConfiguration{
						Path:      path,
						SizeBytes: 1 << 20,
					},
				},
			},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, filePool)
}

func TestNewFilePoolFromConfigurationBlockDeviceFailure(t *testing.T) {
	// Pointing the block device at a path that cannot be opened
	// should cause creation to fail, returning a wrapped error
	// instead of a file pool.
	path := filepath.Join(t.TempDir(), "nonexistent_directory", "blockdevice")
	_, err := os.Stat(path)
	require.True(t, os.IsNotExist(err))
	filePool, err := pool.NewFilePoolFromConfiguration(&filesystem.FilePoolConfiguration{
		Backend: &filesystem.FilePoolConfiguration_BlockDevice{
			BlockDevice: &blockdevice.Configuration{
				Source: &blockdevice.Configuration_File{
					File: &blockdevice.FileConfiguration{
						Path:      path,
						SizeBytes: 1 << 20,
					},
				},
			},
		},
	})
	require.Error(t, err)
	require.Nil(t, filePool)
	require.Contains(t, err.Error(), "Failed to create block device")
}
