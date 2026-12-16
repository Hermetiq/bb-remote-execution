package builder_test

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"sync/atomic"
	"syscall"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/builder"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/random"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
)

// hiddenFilesReproMatcher mimics a virtual backend hidden_files_pattern
// matching macOS AppleDouble files (._*). The virtual backend hides
// matching leaves from ReadDir(), while LookupChild() and the internal
// entries still see them.
func hiddenFilesReproMatcher(s string) bool {
	return hiddenFilesReproPattern.MatchString(s)
}

var hiddenFilesReproPattern = regexp.MustCompile(`^\._`)

// hiddenReproInputs holds the digests of the input trees shared across
// the hidden-files reproduction scenarios.
type hiddenReproInputs struct {
	junkStale, junkFresh, keepBytes, junkInner digest.Digest

	rootWithJunkFile  digest.Digest // work/{._junk:stale, keep}
	rootWithFreshJunk digest.Digest // work/{._junk:fresh, keep}
	rootWithJunkDir   digest.Digest // work/{._junk/{inner}, keep}
	rootWithoutJunk   digest.Digest // work/{keep}
}

func newHiddenReproInputs(t *testing.T, storage *persistentWorkspaceTestStorage) hiddenReproInputs {
	t.Helper()
	in := hiddenReproInputs{}
	in.junkStale = storage.addBytes([]byte("stale"))
	in.junkFresh = storage.addBytes([]byte("fresh"))
	in.keepBytes = storage.addBytes([]byte("keep"))
	in.junkInner = storage.addBytes([]byte("inner"))

	workWithJunkFile := storage.addDirectory(&remoteexecution.Directory{
		Files: []*remoteexecution.FileNode{
			{Name: "._junk", Digest: in.junkStale.GetProto()},
			{Name: "keep", Digest: in.keepBytes.GetProto()},
		},
	})
	in.rootWithJunkFile = storage.addDirectory(&remoteexecution.Directory{
		Directories: []*remoteexecution.DirectoryNode{{Name: "work", Digest: workWithJunkFile.GetProto()}},
	})

	workWithFreshJunk := storage.addDirectory(&remoteexecution.Directory{
		Files: []*remoteexecution.FileNode{
			{Name: "._junk", Digest: in.junkFresh.GetProto()},
			{Name: "keep", Digest: in.keepBytes.GetProto()},
		},
	})
	in.rootWithFreshJunk = storage.addDirectory(&remoteexecution.Directory{
		Directories: []*remoteexecution.DirectoryNode{{Name: "work", Digest: workWithFreshJunk.GetProto()}},
	})

	junkDir := storage.addDirectory(&remoteexecution.Directory{
		Files: []*remoteexecution.FileNode{{Name: "inner", Digest: in.junkInner.GetProto()}},
	})
	workWithJunkDir := storage.addDirectory(&remoteexecution.Directory{
		Directories: []*remoteexecution.DirectoryNode{{Name: "._junk", Digest: junkDir.GetProto()}},
		Files:       []*remoteexecution.FileNode{{Name: "keep", Digest: in.keepBytes.GetProto()}},
	})
	in.rootWithJunkDir = storage.addDirectory(&remoteexecution.Directory{
		Directories: []*remoteexecution.DirectoryNode{{Name: "work", Digest: workWithJunkDir.GetProto()}},
	})

	workWithoutJunk := storage.addDirectory(&remoteexecution.Directory{
		Files: []*remoteexecution.FileNode{{Name: "keep", Digest: in.keepBytes.GetProto()}},
	})
	in.rootWithoutJunk = storage.addDirectory(&remoteexecution.Directory{
		Directories: []*remoteexecution.DirectoryNode{{Name: "work", Digest: workWithoutJunk.GetProto()}},
	})
	return in
}

// newVirtualReproRoot builds a virtual build directory whose in-memory
// filesystem hides leaves whose names match hiddenFilesReproMatcher.
func newVirtualReproRoot(t *testing.T, storage *persistentWorkspaceTestStorage, allocatorType string) (virtual.PrepopulatedDirectory, builder.BuildDirectory) {
	t.Helper()
	var allocator virtual.StatefulHandleAllocator
	switch allocatorType {
	case "FUSE":
		allocator = virtual.NewFUSEHandleAllocator(random.FastThreadSafeGenerator)
	case "NFS":
		allocator = virtual.NewNFSHandleAllocator(random.NewFastSingleThreadedGenerator())
	default:
		t.Fatalf("Unknown allocator type %q", allocatorType)
	}
	setAttributes := func(virtual.AttributesMask, *virtual.Attributes) {}
	symlinks := virtual.NewHandleAllocatingSymlinkFactory(virtual.NewBaseSymlinkFactory(setAttributes), allocator.New(), path.UNIXFormat)
	devices := virtual.NewHandleAllocatingCharacterDeviceFactory(virtual.BaseCharacterDeviceFactory, allocator.New())
	rootDirectory := virtual.NewInMemoryPrepopulatedDirectory(nil, symlinks, nil, allocator, sort.Sort, hiddenFilesReproMatcher, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, setAttributes, virtual.NoNamedAttributesFactory)
	buildDirectory := builder.NewVirtualBuildDirectory(rootDirectory, storage.fetcher, storage.readInfo, storage.uploader, symlinks, devices, allocator, setAttributes, clock.SystemClock)
	return rootDirectory, buildDirectory
}

// virtualReproWorkDirectory navigates from the session root directory
// down into the action's input root working directory ("root/work").
func virtualReproWorkDirectory(t *testing.T, rootDirectory virtual.PrepopulatedDirectory, sessionPath string) virtual.PrepopulatedDirectory {
	t.Helper()
	sessionChild, err := rootDirectory.LookupChild(path.MustNewComponent(sessionPath))
	require.NoError(t, err)
	sessionDirectory, _ := sessionChild.GetPair()
	require.NotNil(t, sessionDirectory)
	inputChild, err := sessionDirectory.LookupChild(path.MustNewComponent("root"))
	require.NoError(t, err)
	inputDirectory, _ := inputChild.GetPair()
	require.NotNil(t, inputDirectory)
	workChild, err := inputDirectory.LookupChild(path.MustNewComponent("work"))
	require.NoError(t, err)
	workDirectory, _ := workChild.GetPair()
	require.NotNil(t, workDirectory)
	return workDirectory
}

// readVirtualLeaf reads the full contents of a leaf stored directly
// underneath the provided virtual directory.
func readVirtualLeaf(t *testing.T, directory virtual.PrepopulatedDirectory, name string) []byte {
	t.Helper()
	child, err := directory.LookupChild(path.MustNewComponent(name))
	require.NoError(t, err, "LookupChild(%q)", name)
	_, leaf := child.GetPair()
	require.NotNil(t, leaf, "%q is not a leaf", name)
	buffer := make([]byte, 256)
	count, _, readStatus := leaf.VirtualRead(context.Background(), buffer, 0)
	require.Equal(t, virtual.StatusOK, readStatus, "VirtualRead(%q)", name)
	return buffer[:count]
}

func childNames(children []filesystem.FileInfo) []string {
	out := make([]string, 0, len(children))
	for _, c := range children {
		out = append(out, c.Name().String())
	}
	return out
}

// TestPersistentWorkerWorkspaceHiddenFilesCleaner exercises the
// persistent worker workspace cleaner through the full Prepare flow.
// On the virtual backend, hidden leaves (e.g. macOS ._*) are invisible
// to ReadDir(); before the fix they survived cleaning and made the next
// action's Prepare fail with EEXIST/ENOTDIR or leaked stale contents.
// After the fix they are removed like any other stale entry.
func TestPersistentWorkerWorkspaceHiddenFilesCleaner(t *testing.T) {
	t.Run("Virtual", func(t *testing.T) {
		for _, allocatorType := range []string{"FUSE", "NFS"} {
			t.Run(allocatorType, func(t *testing.T) {
				storage := newPersistentWorkspaceTestStorage(t)
				in := newHiddenReproInputs(t, storage)
				rootDirectory, buildDirectory := newVirtualReproRoot(t, storage, allocatorType)
				var nextID atomic.Uint64
				creator := builder.NewSharedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(buildDirectory), &nextID, false)
				workspace, err := builder.NewPersistentWorkerWorkspace(context.Background(), creator, pool.EmptyFilePool, "work", nil, nil)
				require.NoError(t, err)
				defer func() {
					require.NoError(t, workspace.Close(context.Background(), func(context.Context) error { return nil }))
				}()
				sessionPath := workspace.GetBuildDirectoryPath().GetUNIXString()
				outputs := persistentWorkspaceTestOutputs(t, "work")

				// First action materializes a hidden leaf work/._junk.
				firstLease, err := workspace.Prepare(context.Background(), in.rootWithJunkFile, outputs)
				require.NoError(t, err, "first Prepare")
				workDirectory := virtualReproWorkDirectory(t, rootDirectory, sessionPath)
				require.Equal(t, "stale", string(readVirtualLeaf(t, workDirectory, "._junk")))
				firstLease.Release()

				// Hidden leaf collision (file vs file): previously EEXIST.
				secondLease, err := workspace.Prepare(context.Background(), in.rootWithFreshJunk, outputs)
				require.NoError(t, err, "second Prepare with same hidden file name (file vs file)")
				workDirectory = virtualReproWorkDirectory(t, rootDirectory, sessionPath)
				require.Equal(t, "fresh", string(readVirtualLeaf(t, workDirectory, "._junk")), "hidden leaf should be replaced by fresh input")
				secondLease.Release()

				// Hidden leaf collision (directory vs file): previously ENOTDIR.
				thirdLease, err := workspace.Prepare(context.Background(), in.rootWithJunkDir, outputs)
				require.NoError(t, err, "third Prepare with hidden directory over stale leaf (dir vs file)")
				workDirectory = virtualReproWorkDirectory(t, rootDirectory, sessionPath)
				junkChild, err := workDirectory.LookupChild(path.MustNewComponent("._junk"))
				require.NoError(t, err)
				junkDirectory, _ := junkChild.GetPair()
				require.NotNil(t, junkDirectory, "._junk should now be a directory")
				_, err = junkDirectory.LookupChild(path.MustNewComponent("inner"))
				require.NoError(t, err)
				thirdLease.Release()

				// Session must still be usable (no teardown).
				fourthLease, err := workspace.Prepare(context.Background(), in.rootWithoutJunk, outputs)
				require.NoError(t, err, "fourth Prepare after collisions (session continuity)")
				// Hidden leaf dropped from the input must be removed (no stale retention).
				workDirectory = virtualReproWorkDirectory(t, rootDirectory, sessionPath)
				_, err = workDirectory.LookupChild(path.MustNewComponent("._junk"))
				require.ErrorIs(t, err, syscall.ENOENT, "hidden leaf not in this action's input must be cleaned up")
				fourthLease.Release()
			})
		}
	})

	t.Run("Native", func(t *testing.T) {
		// The native backend never hides entries, so cleaning always
		// removed hidden-named files. This subtest is a regression
		// guard that ReadDirAll keeps native behavior consistent and
		// that both backends agree for the same workload.
		storage := newPersistentWorkspaceTestStorage(t)
		in := newHiddenReproInputs(t, storage)
		rootDirectory, nativePath := storage.newNativeRoot()
		var nextID atomic.Uint64
		creator := builder.NewSharedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(rootDirectory), &nextID, false)
		workspace, err := builder.NewPersistentWorkerWorkspace(context.Background(), creator, pool.EmptyFilePool, "work", nil, nil)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, workspace.Close(context.Background(), func(context.Context) error { return nil }))
		}()
		workspacePath := filepath.Join(nativePath, workspace.GetBuildDirectoryPath().GetUNIXString())
		workingPath := filepath.Join(workspacePath, "root", "work")
		outputs := persistentWorkspaceTestOutputs(t, "work")

		firstLease, err := workspace.Prepare(context.Background(), in.rootWithJunkFile, outputs)
		require.NoError(t, err)
		require.Equal(t, "stale", string(mustReadFile(t, filepath.Join(workingPath, "._junk"))))
		firstLease.Release()

		secondLease, err := workspace.Prepare(context.Background(), in.rootWithFreshJunk, outputs)
		require.NoError(t, err)
		require.Equal(t, "fresh", string(mustReadFile(t, filepath.Join(workingPath, "._junk"))))
		secondLease.Release()

		thirdLease, err := workspace.Prepare(context.Background(), in.rootWithoutJunk, outputs)
		require.NoError(t, err)
		_, err = os.Stat(filepath.Join(workingPath, "._junk"))
		require.ErrorIs(t, err, syscall.ENOENT, "hidden-named file not in this action's input must be cleaned up")
		thirdLease.Release()
	})
}

// TestVirtualBuildDirectoryMergeHiddenLeafCollision exercises the merge
// step in isolation, i.e. without the cleaner running in between. This
// directly verifies that mergeVirtualBuildDirectoryContents tolerates a
// hidden survivor leaf colliding with an incoming file (EEXIST path)
// and with an incoming directory (ENOTDIR path).
func TestVirtualBuildDirectoryMergeHiddenLeafCollision(t *testing.T) {
	for _, allocatorType := range []string{"FUSE", "NFS"} {
		t.Run(allocatorType, func(t *testing.T) {
			storage := newPersistentWorkspaceTestStorage(t)
			in := newHiddenReproInputs(t, storage)
			rootDirectory, buildDirectory := newVirtualReproRoot(t, storage, allocatorType)
			ctrl := gomock.NewController(t)
			errorLogger := mock.NewMockErrorLogger(ctrl)

			// Initial merge creates a hidden leaf work/._junk.
			require.NoError(t, buildDirectory.MergeDirectoryContents(context.Background(), errorLogger, in.rootWithJunkFile, nil, nil))

			workChild, err := rootDirectory.LookupChild(path.MustNewComponent("work"))
			require.NoError(t, err)
			workDirectory, _ := workChild.GetPair()
			require.NotNil(t, workDirectory)
			require.Equal(t, "stale", string(readVirtualLeaf(t, workDirectory, "._junk")), "first merge creates the hidden leaf")
			// Sanity check: the hidden matcher is honored by ReadDir.
			children, err := workDirectory.ReadDir()
			require.NoError(t, err)
			require.NotContains(t, childNames(children), "._junk", "ReadDir must hide the leaf on the virtual backend")
			// ... while ReadDirAll exposes it.
			allChildren, err := workDirectory.ReadDirAll()
			require.NoError(t, err)
			require.Contains(t, childNames(allChildren), "._junk", "ReadDirAll must include hidden leaves")

			// Second merge carrying a same-named file: previously EEXIST.
			require.NoError(t, buildDirectory.MergeDirectoryContents(context.Background(), errorLogger, in.rootWithFreshJunk, nil, nil), "leaf vs hidden leaf must not fail with EEXIST")
			require.Equal(t, "fresh", string(readVirtualLeaf(t, workDirectory, "._junk")), "hidden survivor leaf should be replaced")

			// Third merge carrying a directory over the hidden leaf: previously ENOTDIR.
			require.NoError(t, buildDirectory.MergeDirectoryContents(context.Background(), errorLogger, in.rootWithJunkDir, nil, nil), "directory vs hidden leaf must not fail with ENOTDIR")
			junkChild, err := workDirectory.LookupChild(path.MustNewComponent("._junk"))
			require.NoError(t, err)
			junkDirectory, _ := junkChild.GetPair()
			require.NotNil(t, junkDirectory, "._junk should now be a directory")
			_, err = junkDirectory.LookupChild(path.MustNewComponent("inner"))
			require.NoError(t, err)
		})
	}
}

func mustReadFile(t *testing.T, p string) []byte {
	t.Helper()
	b, err := os.ReadFile(p)
	require.NoError(t, err)
	return b
}
