package main

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	virtual_configuration "github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual/configuration"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/bb_worker"
	virtual_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/configuration/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/blockdevice"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/program"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/stretchr/testify/require"

	"google.golang.org/protobuf/types/known/durationpb"
)

// TestPersistentWorkerInputsNFSv4 mounts a build directory using macOS's
// NFSv4 client, and checks that a process that remains running observes
// the changes that bb_worker makes to its input root between actions.
func TestPersistentWorkerInputsNFSv4(t *testing.T) {
	// Paths of UNIX sockets are limited to 104 bytes, which paths
	// returned by t.TempDir() may exceed.
	temporaryDirectory, err := os.MkdirTemp("", "bb-worker-")
	require.NoError(t, err)
	defer os.RemoveAll(temporaryDirectory)
	mountPath := filepath.Join(temporaryDirectory, "build")
	require.NoError(t, os.Mkdir(mountPath, 0o777))

	mount, handleAllocator, err := virtual_configuration.NewMountFromConfiguration(
		&virtual_pb.MountConfiguration{
			MountPath: mountPath,
			Backend: &virtual_pb.MountConfiguration_Nfsv4{
				Nfsv4: &virtual_pb.NFSv4MountConfiguration{
					EnforcedLeaseTime:  &durationpb.Duration{Seconds: 120},
					AnnouncedLeaseTime: &durationpb.Duration{Seconds: 60},
					OperatingSystem: &virtual_pb.NFSv4MountConfiguration_Darwin{
						Darwin: &virtual_pb.NFSv4DarwinMountConfiguration{
							SocketPath: filepath.Join(temporaryDirectory, "nfsv4"),
						},
					},
				},
			},
		},
		"bb_worker_test",
		/* rootDirectory = */ virtual_configuration.ShortAttributeCaching,
		/* childDirectories = */ getChildDirectoriesAttributeCaching([]*bb_worker.RunnerConfiguration{
			{EnablePersistentWorkers: true},
		}),
		/* leaves = */ virtual_configuration.LongAttributeCaching,
		/* caseSensitive = */ true,
	)
	require.NoError(t, err)

	blockDevice, sectorSizeBytes, sectorCount, err := blockdevice.NewBlockDeviceFromFile(
		filepath.Join(temporaryDirectory, "file_pool"),
		/* minimumSizeBytes = */ 1<<20,
		/* zeroInitialize = */ false,
	)
	require.NoError(t, err)
	defer blockDevice.Close()

	defaultAttributesSetter := func(requested virtual.AttributesMask, attributes *virtual.Attributes) {}
	fileAllocator := virtual.NewHandleAllocatingFileAllocator(
		virtual.NewPoolBackedFileAllocator(
			pool.NewBlockDeviceBackedFilePool(
				blockDevice,
				pool.NewBitmapSectorAllocator(uint32(sectorCount)),
				sectorSizeBytes,
			),
			util.DefaultErrorLogger,
			defaultAttributesSetter,
			virtual.NoNamedAttributesFactory,
		),
		handleAllocator,
	)
	rootDirectory := virtual.NewInMemoryPrepopulatedDirectory(
		fileAllocator,
		virtual.NewHandleAllocatingSymlinkFactory(
			virtual.NewBaseSymlinkFactory(defaultAttributesSetter),
			handleAllocator.New(),
			path.UNIXFormat,
		),
		util.DefaultErrorLogger,
		handleAllocator,
		sort.Sort,
		/* hiddenFilesMatcher = */ func(string) bool { return false },
		clock.SystemClock,
		virtual.CaseSensitiveComponentNormalizer,
		defaultAttributesSetter,
		virtual.NoNamedAttributesFactory,
	)

	// Changes are made without going through the mount point, just
	// like bb_worker does when preparing the input root of an action.
	createFile := func(directory virtual.PrepopulatedDirectory, name, contents string) {
		file, err := fileAllocator.NewFile(pool.ZeroHoleSource, false, 0, virtual.ShareMaskWrite)
		require.NoError(t, err)
		n, s := file.VirtualWrite(t.Context(), []byte(contents), 0)
		require.Equal(t, virtual.StatusOK, s)
		require.Equal(t, len(contents), n)
		file.VirtualClose(virtual.ShareMaskWrite)
		require.NoError(t, directory.CreateChildren(map[path.Component]virtual.InitialChild{
			path.MustNewComponent(name): virtual.InitialChild{}.FromLeaf(file),
		}, false))
	}

	inputRootPath := filepath.Join(mountPath, "1", "root")
	requireInputs := func(present map[string]string, absent ...string) {
		for name, contents := range present {
			// Call stat() before reading the file, as opening a
			// file causes cached attributes to be refreshed.
			fileInfo, err := os.Stat(filepath.Join(inputRootPath, name))
			require.NoError(t, err)
			require.Equal(t, int64(len(contents)), fileInfo.Size(), name)
			data, err := os.ReadFile(filepath.Join(inputRootPath, name))
			require.NoError(t, err)
			require.Equal(t, contents, string(data), name)
		}
		for _, name := range absent {
			_, err := os.Stat(filepath.Join(inputRootPath, name))
			require.ErrorIs(t, err, os.ErrNotExist, name)
		}
	}
	requireListing := func(expected ...string) {
		entries, err := os.ReadDir(filepath.Join(inputRootPath, "src"))
		require.NoError(t, err)
		var names []string
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		require.Equal(t, expected, names)
	}

	// Keep the mount in a separate goroutine, so that it is also removed
	// if any of the checks below fail.
	ctx, cancel := context.WithCancel(context.Background())
	mounted := make(chan struct{})
	terminated := make(chan error, 1)
	go func() {
		terminated <- program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			if err := mount.Expose(dependenciesGroup, rootDirectory); err != nil {
				return err
			}
			close(mounted)
			<-ctx.Done()
			return nil
		})
	}()
	select {
	case <-mounted:
	case err := <-terminated:
		cancel()
		require.NoError(t, err)
	}
	defer func() {
		cancel()
		require.NoError(t, <-terminated)
	}()

	buildDirectory, err := rootDirectory.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("1"))
	require.NoError(t, err)
	inputRoot, err := buildDirectory.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("root"))
	require.NoError(t, err)
	src, err := inputRoot.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("src"))
	require.NoError(t, err)

	// First action.
	createFile(src, "changed.h", "Version 1")
	createFile(src, "removed.h", "Removed")
	requireInputs(map[string]string{
		"src/changed.h": "Version 1",
		"src/removed.h": "Removed",
	}, "src/added.h", "src/new/nested.h")
	requireListing("changed.h", "removed.h")

	// Second action.
	require.NoError(t, src.Remove(path.MustNewComponent("changed.h")))
	require.NoError(t, src.Remove(path.MustNewComponent("removed.h")))
	createFile(src, "added.h", "Added")
	createFile(src, "changed.h", "Version two")
	newDirectory, err := src.CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("new"))
	require.NoError(t, err)
	createFile(newDirectory, "nested.h", "Nested")
	requireInputs(map[string]string{
		"src/added.h":      "Added",
		"src/changed.h":    "Version two",
		"src/new/nested.h": "Nested",
	}, "src/removed.h")
	requireListing("added.h", "changed.h", "new")

	// Third action.
	require.NoError(t, src.RemoveAll(path.MustNewComponent("new")))
	requireInputs(map[string]string{
		"src/added.h":   "Added",
		"src/changed.h": "Version two",
	}, "src/new", "src/new/nested.h", "src/removed.h")
	requireListing("added.h", "changed.h")
}
