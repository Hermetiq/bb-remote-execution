package builder_test

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"sync/atomic"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/builder"
	re_cas "github.com/buildbarn/bb-remote-execution/pkg/cas"
	"github.com/buildbarn/bb-remote-execution/pkg/cleaner"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/random"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type persistentWorkspaceTestStorage struct {
	test        *testing.T
	function    digest.Function
	directories map[digest.Digest]*remoteexecution.Directory
	contents    map[digest.Digest][]byte
	fetcher     *mock.MockDirectoryFetcher
	readInfo    cas.ReadInfo
	uploader    *mock.MockBlobUploader
}

func newPersistentWorkspaceTestStorage(test *testing.T) *persistentWorkspaceTestStorage {
	ctrl := gomock.NewController(test)
	storage := &persistentWorkspaceTestStorage{
		test:        test,
		function:    digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256),
		directories: map[digest.Digest]*remoteexecution.Directory{},
		contents:    map[digest.Digest][]byte{},
		fetcher:     mock.NewMockDirectoryFetcher(ctrl),
		uploader:    mock.NewMockBlobUploader(ctrl),
	}
	storage.fetcher.EXPECT().GetDirectory(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, directoryDigest digest.Digest) (*remoteexecution.Directory, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if directory, ok := storage.directories[directoryDigest]; ok {
			return directory, nil
		}
		return nil, status.Error(codes.NotFound, "Missing directory")
	}).AnyTimes()
	storage.readInfo = newPersistentWorkerTestReadInfo(ctrl, func(blobDigest digest.Digest) ([]byte, bool) {
		contents, ok := storage.contents[blobDigest]
		return contents, ok
	})
	return storage
}

func (storage *persistentWorkspaceTestStorage) addBytes(contents []byte) digest.Digest {
	generator := storage.function.NewGenerator(int64(len(contents)))
	_, err := generator.Write(contents)
	require.NoError(storage.test, err)
	blobDigest := generator.Sum()
	storage.contents[blobDigest] = contents
	return blobDigest
}

func (storage *persistentWorkspaceTestStorage) addDirectory(directory *remoteexecution.Directory) digest.Digest {
	contents, err := proto.Marshal(directory)
	require.NoError(storage.test, err)
	directoryDigest := storage.addBytes(contents)
	storage.directories[directoryDigest] = directory
	return directoryDigest
}

func (storage *persistentWorkspaceTestStorage) newNativeRoot() (builder.BuildDirectory, string) {
	directoryPath := storage.test.TempDir()
	directory, err := filesystem.NewLocalDirectory(path.LocalFormat.NewParser(directoryPath))
	require.NoError(storage.test, err)
	storage.test.Cleanup(func() { require.NoError(storage.test, directory.Close()) })
	return builder.NewNaiveBuildDirectory(directory, storage.fetcher, re_cas.NewCASFileFetcher(storage.readInfo), semaphore.NewWeighted(1), storage.uploader), directoryPath
}

func persistentWorkspaceTestOutputs(test *testing.T, workingDirectory string) *builder.OutputHierarchy {
	outputs, err := builder.NewOutputHierarchy(&remoteexecution.Command{WorkingDirectory: workingDirectory, OutputPaths: []string{"out/result"}})
	require.NoError(test, err)
	return outputs
}

func TestPersistentWorkerWorkspaceReconciliation(test *testing.T) {
	storage := newPersistentWorkspaceTestStorage(test)
	rootDirectory, nativePath := storage.newNativeRoot()
	var nextID atomic.Uint64
	var cleans int
	creator := builder.NewSharedBuildDirectoryCreator(builder.NewCleanBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(rootDirectory), cleaner.NewIdleInvoker(func(context.Context) error {
		cleans++
		return nil
	})), &nextID, false)
	workspace, err := builder.NewPersistentWorkerWorkspace(context.Background(), creator, pool.EmptyFilePool, "pkg/work", nil, nil)
	require.NoError(test, err)
	workspacePath := filepath.Join(nativePath, workspace.GetBuildDirectoryPath().GetUNIXString())
	workingPath := filepath.Join(workspacePath, "root", "pkg", "work")
	outputs := persistentWorkspaceTestOutputs(test, "pkg/work")
	firstContents := storage.addBytes([]byte("first"))
	firstWork := storage.addDirectory(&remoteexecution.Directory{Files: []*remoteexecution.FileNode{{Name: "source", Digest: firstContents.GetProto()}, {Name: "removed", Digest: firstContents.GetProto()}}})
	firstPackage := storage.addDirectory(&remoteexecution.Directory{Directories: []*remoteexecution.DirectoryNode{{Name: "work", Digest: firstWork.GetProto()}}})
	firstRoot := storage.addDirectory(&remoteexecution.Directory{Directories: []*remoteexecution.DirectoryNode{{Name: "pkg", Digest: firstPackage.GetProto()}}})
	firstContext, cancelFirst := context.WithCancel(context.Background())
	defer cancelFirst()
	firstLease, err := workspace.Prepare(firstContext, firstRoot, outputs)
	require.NoError(test, err)
	workingHandle, err := os.Open(workingPath)
	require.NoError(test, err)
	defer workingHandle.Close()
	workingInfo, err := workingHandle.Stat()
	require.NoError(test, err)
	for _, filename := range []string{"root/pkg/work/out/result", "root/pkg/work/undeclared", "stdout", "stderr", "server_logs/old", "session_logs/stderr", "tmp/compiler-cache"} {
		require.NoError(test, os.WriteFile(filepath.Join(workspacePath, filename), []byte("old"), 0o600))
	}
	outsidePath := test.TempDir()
	require.NoError(test, os.WriteFile(filepath.Join(outsidePath, "keep"), []byte("safe"), 0o600))
	require.NoError(test, os.Symlink(outsidePath, filepath.Join(workingPath, "stale-link")))
	_, err = workspace.Prepare(context.Background(), firstRoot, outputs)
	require.Error(test, err)
	stopCalls := 0
	stopWorker := func(context.Context) error {
		stopCalls++
		_, err := os.Stat(workingPath)
		require.NoError(test, err)
		require.NoError(test, workingHandle.Close())
		return nil
	}
	require.Error(test, workspace.Close(context.Background(), stopWorker))
	require.Zero(test, stopCalls)
	firstLease.Release()
	firstLease.Release()
	cancelFirst()
	require.Equal(test, 1, cleans)
	_, err = os.Stat(filepath.Join(workingPath, "out/result"))
	require.NoError(test, err)

	secondContents := storage.addBytes([]byte("second"))
	secondWork := storage.addDirectory(&remoteexecution.Directory{
		Files:    []*remoteexecution.FileNode{{Name: "source", Digest: secondContents.GetProto(), IsExecutable: true}},
		Symlinks: []*remoteexecution.SymlinkNode{{Name: "new-link", Target: "source"}},
	})
	secondPackage := storage.addDirectory(&remoteexecution.Directory{Directories: []*remoteexecution.DirectoryNode{{Name: "work", Digest: secondWork.GetProto()}}})
	secondRoot := storage.addDirectory(&remoteexecution.Directory{Directories: []*remoteexecution.DirectoryNode{{Name: "pkg", Digest: secondPackage.GetProto()}}})
	secondLease, err := workspace.Prepare(context.Background(), secondRoot, outputs)
	require.NoError(test, err)
	newWorkingInfo, err := os.Stat(workingPath)
	require.NoError(test, err)
	require.True(test, os.SameFile(workingInfo, newWorkingInfo))
	contents, err := os.ReadFile(filepath.Join(workingPath, "source"))
	require.NoError(test, err)
	require.Equal(test, "second", string(contents))
	sourceInfo, err := os.Stat(filepath.Join(workingPath, "source"))
	require.NoError(test, err)
	if runtime.GOOS != "windows" {
		require.NotZero(test, sourceInfo.Mode()&0o111)
	}
	target, err := os.Readlink(filepath.Join(workingPath, "new-link"))
	require.NoError(test, err)
	require.Equal(test, "source", target)
	for _, filename := range []string{"root/pkg/work/out/result", "root/pkg/work/removed", "root/pkg/work/undeclared", "root/pkg/work/stale-link", "stdout", "stderr", "server_logs/old"} {
		_, err := os.Lstat(filepath.Join(workspacePath, filename))
		require.True(test, os.IsNotExist(err))
	}
	for _, filename := range []string{"session_logs/stderr", "tmp/compiler-cache"} {
		_, err := os.Stat(filepath.Join(workspacePath, filename))
		require.NoError(test, err)
	}
	_, err = os.Stat(filepath.Join(outsidePath, "keep"))
	require.NoError(test, err)
	secondLease.Release()
	require.NoError(test, workspace.Close(context.Background(), stopWorker))
	require.NoError(test, workspace.Close(context.Background(), stopWorker))
	require.Equal(test, 1, stopCalls)
	require.Equal(test, 2, cleans)
	_, err = os.Stat(workspacePath)
	require.True(test, os.IsNotExist(err))
}

func TestPersistentWorkerWorkspaceRetainsToolFiles(test *testing.T) {
	storage := newPersistentWorkspaceTestStorage(test)
	rootDirectory, nativePath := storage.newNativeRoot()
	var nextID atomic.Uint64
	creator := builder.NewSharedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(rootDirectory), &nextID, false)
	workspace, err := builder.NewPersistentWorkerWorkspace(context.Background(), creator, pool.EmptyFilePool, "work", []string{"tools/bin/compiler"}, nil)
	require.NoError(test, err)
	defer func() {
		require.NoError(test, workspace.Close(context.Background(), func(context.Context) error { return nil }))
	}()
	toolDigest := storage.addBytes([]byte("compiler"))
	inputRoot := func(source string) digest.Digest {
		sourceDigest := storage.addBytes([]byte(source))
		binaryDirectory := storage.addDirectory(&remoteexecution.Directory{Files: []*remoteexecution.FileNode{
			{Name: "compiler", Digest: toolDigest.GetProto(), IsExecutable: true},
			{Name: "source", Digest: sourceDigest.GetProto()},
		}})
		toolDirectory := storage.addDirectory(&remoteexecution.Directory{Directories: []*remoteexecution.DirectoryNode{{Name: "bin", Digest: binaryDirectory.GetProto()}}})
		return storage.addDirectory(&remoteexecution.Directory{
			Files:       []*remoteexecution.FileNode{{Name: "compiler", Digest: sourceDigest.GetProto()}},
			Directories: []*remoteexecution.DirectoryNode{{Name: "tools", Digest: toolDirectory.GetProto()}},
		})
	}
	outputs := persistentWorkspaceTestOutputs(test, "work")
	firstLease, err := workspace.Prepare(context.Background(), inputRoot("first"), outputs)
	require.NoError(test, err)
	firstLease.Release()
	rootPath := filepath.Join(nativePath, workspace.GetBuildDirectoryPath().GetUNIXString(), "root")
	toolPath := filepath.Join(rootPath, "tools", "bin", "compiler")
	toolFile, err := os.Open(toolPath)
	require.NoError(test, err)
	defer toolFile.Close()
	toolInfo, err := toolFile.Stat()
	require.NoError(test, err)
	stalePath := filepath.Join(rootPath, "tools", "bin", "stale")
	require.NoError(test, os.WriteFile(stalePath, []byte("stale"), 0o666))
	delete(storage.contents, toolDigest)
	secondLease, err := workspace.Prepare(context.Background(), inputRoot("second"), outputs)
	require.NoError(test, err)
	defer secondLease.Release()
	newToolInfo, err := os.Stat(toolPath)
	require.NoError(test, err)
	require.True(test, os.SameFile(toolInfo, newToolInfo))
	for _, sourcePath := range []string{"compiler", "tools/bin/source"} {
		contents, err := os.ReadFile(filepath.Join(rootPath, sourcePath))
		require.NoError(test, err)
		require.Equal(test, "second", string(contents))
	}
	require.NoFileExists(test, stalePath)
}

func TestPersistentWorkerWorkspaceUnmarkedTools(test *testing.T) {
	storage := newPersistentWorkspaceTestStorage(test)
	rootDirectory, nativePath := storage.newNativeRoot()
	var nextID atomic.Uint64
	creator := builder.NewSharedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(rootDirectory), &nextID, false)
	workspace, err := builder.NewPersistentWorkerWorkspace(context.Background(), creator, pool.EmptyFilePool, "", nil, nil)
	require.NoError(test, err)
	defer func() {
		require.NoError(test, workspace.Close(context.Background(), func(context.Context) error { return nil }))
	}()
	rootPath := filepath.Join(nativePath, workspace.GetBuildDirectoryPath().GetUNIXString(), "root")
	outputs := persistentWorkspaceTestOutputs(test, "")

	// Every action has the same compiler, while the other files differ.
	var compilerInfo os.FileInfo
	for actionIndex, files := range []map[string]string{
		{"compiler": "tool", "source": "first", "removed": "contents", "executable": "contents"},
		{"compiler": "tool", "source": "second", "added": "contents", "executable": "contents"},
		{"compiler": "tool", "source": "second"},
		{"compiler": "tool", "source": "third", "removed": "contents"},
	} {
		inputs := map[string]*remoteexecution.FileNode{}
		directory := &remoteexecution.Directory{}
		for _, name := range slices.Sorted(maps.Keys(files)) {
			file := &remoteexecution.FileNode{
				Name:   name,
				Digest: storage.addBytes([]byte(files[name])).GetProto(),
				// Contents that don't change, but a mode that does.
				IsExecutable: name == "compiler" || (name == "executable" && actionIndex == 1),
			}
			inputs[name] = file
			directory.Files = append(directory.Files, file)
		}
		lease, err := workspace.PrepareWithUnmarkedTools(context.Background(), storage.addDirectory(directory), inputs, outputs)
		require.NoError(test, err)

		// Exactly the files of this action should be present.
		entries, err := os.ReadDir(rootPath)
		require.NoError(test, err)
		actual := map[string]string{}
		for _, entry := range entries {
			if entry.Name() == "out" {
				continue
			}
			contents, err := os.ReadFile(filepath.Join(rootPath, entry.Name()))
			require.NoError(test, err)
			actual[entry.Name()] = string(contents)
			info, err := entry.Info()
			require.NoError(test, err)
			if runtime.GOOS != "windows" {
				require.Equal(test, inputs[entry.Name()].IsExecutable, info.Mode()&0o100 != 0)
			}
		}
		require.Equal(test, files, actual)

		// The compiler must not be replaced, as it's still running.
		info, err := os.Stat(filepath.Join(rootPath, "compiler"))
		require.NoError(test, err)
		if compilerInfo != nil {
			require.True(test, os.SameFile(compilerInfo, info))
		}
		compilerInfo = info

		// Outputs must not remain present while the compiler is idle.
		require.NoError(test, os.WriteFile(filepath.Join(rootPath, "out", "result"), []byte("output"), 0o666))
		require.NoError(test, lease.Clean())
		require.NoDirExists(test, filepath.Join(rootPath, "out"))
		lease.Release()
	}
}

func TestPersistentWorkerWorkspaceUnmarkedToolsOutputIsInput(test *testing.T) {
	// Buck2's incremental_remote_outputs passes the outputs of the
	// previous run of an action as inputs. The compiler overwrites them,
	// so they must be restored, even if the next action has the same ones.
	for _, outputPath := range []string{"out/result", "out", ""} {
		test.Run("Output="+outputPath, func(test *testing.T) {
			storage := newPersistentWorkspaceTestStorage(test)
			rootDirectory, nativePath := storage.newNativeRoot()
			var nextID atomic.Uint64
			creator := builder.NewSharedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(rootDirectory), &nextID, false)
			workspace, err := builder.NewPersistentWorkerWorkspace(context.Background(), creator, pool.EmptyFilePool, "", nil, nil)
			require.NoError(test, err)
			defer func() {
				require.NoError(test, workspace.Close(context.Background(), func(context.Context) error { return nil }))
			}()
			outputs, err := builder.NewOutputHierarchy(&remoteexecution.Command{OutputPaths: []string{outputPath}})
			require.NoError(test, err)

			compiler := &remoteexecution.FileNode{Name: "compiler", Digest: storage.addBytes([]byte("tool")).GetProto(), IsExecutable: true}
			result := &remoteexecution.FileNode{Name: "result", Digest: storage.addBytes([]byte("previous")).GetProto()}
			rootDigest := storage.addDirectory(&remoteexecution.Directory{
				Files:       []*remoteexecution.FileNode{compiler},
				Directories: []*remoteexecution.DirectoryNode{{Name: "out", Digest: storage.addDirectory(&remoteexecution.Directory{Files: []*remoteexecution.FileNode{result}}).GetProto()}},
			})
			inputs := map[string]*remoteexecution.FileNode{"compiler": compiler, "out/result": result}

			resultPath := filepath.Join(nativePath, workspace.GetBuildDirectoryPath().GetUNIXString(), "root", "out", "result")
			for range 3 {
				lease, err := workspace.PrepareWithUnmarkedTools(context.Background(), rootDigest, inputs, outputs)
				require.NoError(test, err)
				contents, err := os.ReadFile(resultPath)
				require.NoError(test, err)
				require.Equal(test, "previous", string(contents))

				require.NoError(test, os.Remove(resultPath))
				require.NoError(test, os.WriteFile(resultPath, []byte("next"), 0o666))
				require.NoError(test, lease.Clean())
				require.NoFileExists(test, resultPath)
				lease.Release()
			}
		})
	}
}

func TestPersistentWorkerWorkspaceToolFileReplaced(test *testing.T) {
	for _, replacement := range []string{"Missing", "Directory", "Symlink"} {
		test.Run(replacement, func(test *testing.T) {
			storage := newPersistentWorkspaceTestStorage(test)
			rootDirectory, nativePath := storage.newNativeRoot()
			var nextID atomic.Uint64
			creator := builder.NewSharedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(rootDirectory), &nextID, false)
			workspace, err := builder.NewPersistentWorkerWorkspace(context.Background(), creator, pool.EmptyFilePool, "work", []string{"compiler"}, nil)
			require.NoError(test, err)
			defer func() {
				require.NoError(test, workspace.Close(context.Background(), func(context.Context) error { return nil }))
			}()
			inputDigest := storage.addDirectory(&remoteexecution.Directory{Files: []*remoteexecution.FileNode{{Name: "compiler", Digest: storage.addBytes([]byte("tool")).GetProto()}}})
			outputs := persistentWorkspaceTestOutputs(test, "work")
			lease, err := workspace.Prepare(context.Background(), inputDigest, outputs)
			require.NoError(test, err)
			lease.Release()
			toolPath := filepath.Join(nativePath, workspace.GetBuildDirectoryPath().GetUNIXString(), "root", "compiler")
			require.NoError(test, os.Chmod(toolPath, 0o666))
			require.NoError(test, os.Remove(toolPath))
			switch replacement {
			case "Directory":
				require.NoError(test, os.Mkdir(toolPath, 0o777))
			case "Symlink":
				require.NoError(test, os.Symlink("work", toolPath))
			}
			_, err = workspace.Prepare(context.Background(), inputDigest, outputs)
			require.Error(test, err)
		})
	}
}

func TestPersistentWorkerWorkspaceRetirement(test *testing.T) {
	storage := newPersistentWorkspaceTestStorage(test)
	rootDirectory, nativePath := storage.newNativeRoot()
	var nextID atomic.Uint64
	creator := builder.NewSharedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(rootDirectory), &nextID, false)
	first, err := builder.NewPersistentWorkerWorkspace(context.Background(), creator, pool.EmptyFilePool, "", nil, nil)
	require.NoError(test, err)
	second, err := builder.NewPersistentWorkerWorkspace(context.Background(), creator, pool.EmptyFilePool, "", nil, nil)
	require.NoError(test, err)
	require.NotEqual(test, first.GetBuildDirectoryPath().GetUNIXString(), second.GetBuildDirectoryPath().GetUNIXString())
	firstPath := filepath.Join(nativePath, first.GetBuildDirectoryPath().GetUNIXString())
	require.Error(test, first.Close(context.Background(), func(context.Context) error {
		return status.Error(codes.Unavailable, "Runner disconnected")
	}))
	_, err = os.Stat(firstPath)
	require.NoError(test, err)
	_, err = first.Prepare(context.Background(), storage.addDirectory(&remoteexecution.Directory{}), persistentWorkspaceTestOutputs(test, ""))
	require.Error(test, err)
	require.NoError(test, first.Close(context.Background(), func(context.Context) error { return nil }))
	_, err = os.Stat(firstPath)
	require.True(test, os.IsNotExist(err))
	_, err = os.Stat(filepath.Join(nativePath, second.GetBuildDirectoryPath().GetUNIXString()))
	require.NoError(test, err)
	require.NoError(test, second.Close(context.Background(), func(context.Context) error { return nil }))
}

func TestPersistentWorkerWorkspaceCloseExcludesPreparation(test *testing.T) {
	storage := newPersistentWorkspaceTestStorage(test)
	rootDirectory, nativePath := storage.newNativeRoot()
	var nextID atomic.Uint64
	workspace, err := builder.NewPersistentWorkerWorkspace(context.Background(), builder.NewSharedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(rootDirectory), &nextID, false), pool.EmptyFilePool, "", nil, nil)
	require.NoError(test, err)
	workspacePath := filepath.Join(nativePath, workspace.GetBuildDirectoryPath().GetUNIXString())
	stopEntered := make(chan struct{})
	allowStop := make(chan struct{})
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- workspace.Close(context.Background(), func(context.Context) error {
			close(stopEntered)
			<-allowStop
			return nil
		})
	}()
	<-stopEntered
	_, err = workspace.Prepare(context.Background(), storage.addDirectory(&remoteexecution.Directory{}), persistentWorkspaceTestOutputs(test, ""))
	require.Error(test, err)
	_, err = os.Stat(workspacePath)
	require.NoError(test, err)
	close(allowStop)
	require.NoError(test, <-closeDone)
	_, err = os.Stat(workspacePath)
	require.True(test, os.IsNotExist(err))
}

func TestPersistentWorkerWorkspaceInvalidWorkingDirectory(test *testing.T) {
	for _, workingDirectory := range []string{"../outside", "/absolute", "pkg/../work", "pkg//work", ".", "nul\x00byte"} {
		test.Run(workingDirectory, func(test *testing.T) {
			creator := mock.NewMockBuildDirectoryCreator(gomock.NewController(test))
			_, err := builder.NewPersistentWorkerWorkspace(context.Background(), creator, pool.EmptyFilePool, workingDirectory, nil, nil)
			require.Error(test, err)
		})
	}
}

func TestPersistentWorkerWorkspaceInvalidToolPaths(test *testing.T) {
	for _, toolPaths := range [][]string{{"../outside"}, {"/absolute"}, {"tools/../compiler"}, {"nul\x00byte"}, {"work"}, {"tools", "tools/compiler"}} {
		test.Run(toolPaths[0], func(test *testing.T) {
			creator := mock.NewMockBuildDirectoryCreator(gomock.NewController(test))
			_, err := builder.NewPersistentWorkerWorkspace(context.Background(), creator, pool.EmptyFilePool, "work", toolPaths, nil)
			require.Error(test, err)
		})
	}
}

func TestPersistentWorkerWorkspaceWorkingDirectoryReplaced(test *testing.T) {
	storage := newPersistentWorkspaceTestStorage(test)
	rootDirectory, nativePath := storage.newNativeRoot()
	var nextID atomic.Uint64
	workspace, err := builder.NewPersistentWorkerWorkspace(context.Background(), builder.NewSharedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(rootDirectory), &nextID, false), pool.EmptyFilePool, "work", nil, nil)
	require.NoError(test, err)
	inputDigest := storage.addDirectory(&remoteexecution.Directory{})
	outputs := persistentWorkspaceTestOutputs(test, "work")
	lease, err := workspace.Prepare(context.Background(), inputDigest, outputs)
	require.NoError(test, err)
	lease.Release()
	workingPath := filepath.Join(nativePath, workspace.GetBuildDirectoryPath().GetUNIXString(), "root/work")
	require.NoError(test, os.RemoveAll(workingPath))
	outsidePath := test.TempDir()
	require.NoError(test, os.WriteFile(filepath.Join(outsidePath, "keep"), []byte("safe"), 0o600))
	require.NoError(test, os.Symlink(outsidePath, workingPath))
	_, err = workspace.Prepare(context.Background(), inputDigest, outputs)
	require.Error(test, err)
	_, err = os.Stat(filepath.Join(outsidePath, "keep"))
	require.NoError(test, err)
	require.NoError(test, workspace.Close(context.Background(), func(context.Context) error { return nil }))
}

func TestPersistentWorkerWorkspaceFailedPreparation(test *testing.T) {
	storage := newPersistentWorkspaceTestStorage(test)
	rootDirectory, nativePath := storage.newNativeRoot()
	var nextID atomic.Uint64
	workspace, err := builder.NewPersistentWorkerWorkspace(context.Background(), builder.NewSharedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(rootDirectory), &nextID, false), pool.EmptyFilePool, "", nil, nil)
	require.NoError(test, err)
	missingDirectory := storage.addBytes([]byte("missing directory"))
	_, err = workspace.Prepare(context.Background(), missingDirectory, persistentWorkspaceTestOutputs(test, ""))
	require.Error(test, err)
	_, err = workspace.Prepare(context.Background(), storage.addDirectory(&remoteexecution.Directory{}), persistentWorkspaceTestOutputs(test, ""))
	require.Error(test, err)
	_, err = os.Stat(filepath.Join(nativePath, workspace.GetBuildDirectoryPath().GetUNIXString()))
	require.NoError(test, err)
	require.NoError(test, workspace.Close(context.Background(), func(context.Context) error { return nil }))
}

func TestPersistentWorkerWorkspaceVirtualLifetime(test *testing.T) {
	for _, allocatorType := range []string{"FUSE", "NFS"} {
		test.Run(allocatorType, func(test *testing.T) {
			storage := newPersistentWorkspaceTestStorage(test)
			var allocator virtual.StatefulHandleAllocator
			if allocatorType == "FUSE" {
				allocator = virtual.NewFUSEHandleAllocator(random.FastThreadSafeGenerator)
			} else {
				allocator = virtual.NewNFSHandleAllocator(random.NewFastSingleThreadedGenerator())
			}
			setAttributes := func(virtual.AttributesMask, *virtual.Attributes) {}
			symlinks := virtual.NewHandleAllocatingSymlinkFactory(virtual.NewBaseSymlinkFactory(setAttributes), allocator.New(), path.UNIXFormat)
			devices := virtual.NewHandleAllocatingCharacterDeviceFactory(virtual.BaseCharacterDeviceFactory, allocator.New())
			rootDirectory := virtual.NewInMemoryPrepopulatedDirectory(nil, symlinks, nil, allocator, sort.Sort, func(string) bool { return false }, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, setAttributes, virtual.NoNamedAttributesFactory)
			buildDirectory := builder.NewVirtualBuildDirectory(rootDirectory, storage.fetcher, storage.readInfo, storage.uploader, symlinks, devices, allocator, setAttributes, clock.SystemClock)
			ctrl := gomock.NewController(test)
			filePool := mock.NewMockFilePool(ctrl)
			cacheFile := mock.NewMockFileReadWriter(ctrl)
			filePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(cacheFile, nil)
			cacheFile.EXPECT().WriteAt([]byte("cache"), int64(0)).Return(5, nil)
			cacheFile.EXPECT().Close().Return(nil)
			var nextID atomic.Uint64
			workspace, err := builder.NewPersistentWorkerWorkspace(context.Background(), builder.NewSharedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(buildDirectory), &nextID, false), pool.NewQuotaEnforcingFilePool(filePool, 1, 10), "work", []string{"work/compiler"}, map[path.Component]filesystem.DeviceNumber{path.MustNewComponent("null"): filesystem.NewDeviceNumberFromMajorMinor(1, 3)})
			require.NoError(test, err)
			defer func() {
				require.NoError(test, workspace.Close(context.Background(), func(context.Context) error { return nil }))
			}()
			fileDigest := storage.addBytes([]byte("retained contents"))
			toolFile := &remoteexecution.FileNode{Name: "compiler", Digest: storage.addBytes([]byte("compiler")).GetProto(), IsExecutable: true}
			workDigest := storage.addDirectory(&remoteexecution.Directory{Files: []*remoteexecution.FileNode{toolFile, {Name: "source", Digest: fileDigest.GetProto()}}})
			rootDigest := storage.addDirectory(&remoteexecution.Directory{Directories: []*remoteexecution.DirectoryNode{{Name: "work", Digest: workDigest.GetProto()}, {Name: "lazy", Digest: workDigest.GetProto()}}})
			firstContext, cancelFirst := context.WithCancel(context.Background())
			defer cancelFirst()
			outputs := persistentWorkspaceTestOutputs(test, "work")
			firstLease, err := workspace.Prepare(firstContext, rootDigest, outputs)
			require.NoError(test, err)
			sessionChild, err := rootDirectory.LookupChild(path.MustNewComponent(workspace.GetBuildDirectoryPath().GetUNIXString()))
			require.NoError(test, err)
			sessionDirectory, _ := sessionChild.GetPair()
			temporaryChild, err := sessionDirectory.LookupChild(path.MustNewComponent("tmp"))
			require.NoError(test, err)
			temporaryDirectory, _ := temporaryChild.GetPair()
			var attributes virtual.Attributes
			cacheLeaf, _, _, openStatus := temporaryDirectory.VirtualOpenChild(context.Background(), path.MustNewComponent("cache"), virtual.ShareMaskWrite, &virtual.Attributes{}, nil, 0, &attributes)
			require.Equal(test, virtual.StatusOK, openStatus)
			defer cacheLeaf.VirtualClose(virtual.ShareMaskWrite)
			inputChild, err := sessionDirectory.LookupChild(path.MustNewComponent("root"))
			require.NoError(test, err)
			inputDirectory, _ := inputChild.GetPair()
			workChild, err := inputDirectory.LookupChild(path.MustNewComponent("work"))
			require.NoError(test, err)
			workDirectory, _ := workChild.GetPair()
			toolChild, err := workDirectory.LookupChild(path.MustNewComponent("compiler"))
			require.NoError(test, err)
			_, retainedTool := toolChild.GetPair()
			sourceChild, err := workDirectory.LookupChild(path.MustNewComponent("source"))
			require.NoError(test, err)
			_, retainedSource := sourceChild.GetPair()
			firstLease.Release()
			cancelFirst()
			readBuffer := make([]byte, 32)
			readCount, _, readStatus := retainedSource.VirtualRead(context.Background(), readBuffer, 0)
			require.Equal(test, virtual.StatusOK, readStatus)
			require.Equal(test, "retained contents", string(readBuffer[:readCount]))
			lazyChild, err := inputDirectory.LookupChild(path.MustNewComponent("lazy"))
			require.NoError(test, err)
			lazyDirectory, _ := lazyChild.GetPair()
			_, err = lazyDirectory.LookupChild(path.MustNewComponent("source"))
			require.NoError(test, err)

			newFileDigest := storage.addBytes([]byte("new contents"))
			newWork := storage.addDirectory(&remoteexecution.Directory{Files: []*remoteexecution.FileNode{toolFile, {Name: "source", Digest: newFileDigest.GetProto()}}})
			newRoot := storage.addDirectory(&remoteexecution.Directory{Directories: []*remoteexecution.DirectoryNode{{Name: "work", Digest: newWork.GetProto()}}})
			secondLease, err := workspace.Prepare(context.Background(), newRoot, outputs)
			require.NoError(test, err)
			defer secondLease.Release()
			written, writeStatus := cacheLeaf.VirtualWrite(context.Background(), []byte("cache"), 0)
			require.Equal(test, virtual.StatusOK, writeStatus)
			require.Equal(test, 5, written)
			newWorkChild, err := inputDirectory.LookupChild(path.MustNewComponent("work"))
			require.NoError(test, err)
			newWorkDirectory, _ := newWorkChild.GetPair()
			require.Same(test, workDirectory, newWorkDirectory)
			newToolChild, err := newWorkDirectory.LookupChild(path.MustNewComponent("compiler"))
			require.NoError(test, err)
			_, newTool := newToolChild.GetPair()
			require.Same(test, retainedTool, newTool)
			newSourceChild, err := newWorkDirectory.LookupChild(path.MustNewComponent("source"))
			require.NoError(test, err)
			_, newSource := newSourceChild.GetPair()
			readCount, _, readStatus = newSource.VirtualRead(context.Background(), readBuffer, 0)
			require.Equal(test, virtual.StatusOK, readStatus)
			require.Equal(test, "new contents", string(readBuffer[:readCount]))
			_, err = inputDirectory.LookupChild(path.MustNewComponent("lazy"))
			require.True(test, os.IsNotExist(err))
			delete(storage.contents, fileDigest)
			_, _, readStatus = retainedSource.VirtualRead(context.Background(), readBuffer, 0)
			require.Equal(test, virtual.StatusErrIO, readStatus)
			<-secondLease.Context.Done()
			require.Error(test, workspace.GetIOError())
			secondLease.Release()
			_, err = workspace.Prepare(context.Background(), newRoot, outputs)
			require.Error(test, err)
		})
	}
}

func TestPersistentWorkerWorkspaceVirtualToolFileReplaced(test *testing.T) {
	// Preserved tool files are backed by the Content Addressable Storage,
	// meaning they can't be modified. They can, however, be replaced. The
	// next action must detect this.
	for _, allocatorType := range []string{"FUSE", "NFS"} {
		test.Run(allocatorType, func(test *testing.T) {
			storage := newPersistentWorkspaceTestStorage(test)
			var allocator virtual.StatefulHandleAllocator
			if allocatorType == "FUSE" {
				allocator = virtual.NewFUSEHandleAllocator(random.FastThreadSafeGenerator)
			} else {
				allocator = virtual.NewNFSHandleAllocator(random.NewFastSingleThreadedGenerator())
			}
			setAttributes := func(virtual.AttributesMask, *virtual.Attributes) {}
			symlinks := virtual.NewHandleAllocatingSymlinkFactory(virtual.NewBaseSymlinkFactory(setAttributes), allocator.New(), path.UNIXFormat)
			devices := virtual.NewHandleAllocatingCharacterDeviceFactory(virtual.BaseCharacterDeviceFactory, allocator.New())
			rootDirectory := virtual.NewInMemoryPrepopulatedDirectory(nil, symlinks, nil, allocator, sort.Sort, func(string) bool { return false }, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, setAttributes, virtual.NoNamedAttributesFactory)
			buildDirectory := builder.NewVirtualBuildDirectory(rootDirectory, storage.fetcher, storage.readInfo, storage.uploader, symlinks, devices, allocator, setAttributes, clock.SystemClock)
			ctrl := gomock.NewController(test)
			var nextID atomic.Uint64
			workspace, err := builder.NewPersistentWorkerWorkspace(context.Background(), builder.NewSharedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(buildDirectory), &nextID, false), pool.EmptyFilePool, "work", []string{"work/compiler"}, nil)
			require.NoError(test, err)
			defer func() {
				require.NoError(test, workspace.Close(context.Background(), func(context.Context) error { return nil }))
			}()
			toolDigest := storage.addBytes([]byte("compiler"))
			evilDigest := storage.addBytes([]byte("evil replacement"))
			toolFile := &remoteexecution.FileNode{Name: "compiler", Digest: toolDigest.GetProto(), IsExecutable: true}
			sourceDigest := storage.addBytes([]byte("first"))
			workDigest := storage.addDirectory(&remoteexecution.Directory{Files: []*remoteexecution.FileNode{toolFile, {Name: "source", Digest: sourceDigest.GetProto()}}})
			rootDigest := storage.addDirectory(&remoteexecution.Directory{Directories: []*remoteexecution.DirectoryNode{{Name: "work", Digest: workDigest.GetProto()}}})
			outputs := persistentWorkspaceTestOutputs(test, "work")
			firstLease, err := workspace.Prepare(context.Background(), rootDigest, outputs)
			require.NoError(test, err)
			firstLease.Release()

			// Locate the preserved tool leaf and replace it with a CAS leaf
			// announcing a different digest, simulating an action that
			// overwrote the tool file in place.
			sessionChild, err := rootDirectory.LookupChild(path.MustNewComponent(workspace.GetBuildDirectoryPath().GetUNIXString()))
			require.NoError(test, err)
			sessionDirectory, _ := sessionChild.GetPair()
			inputChild, err := sessionDirectory.LookupChild(path.MustNewComponent("root"))
			require.NoError(test, err)
			inputDirectory, _ := inputChild.GetPair()
			workChild, err := inputDirectory.LookupChild(path.MustNewComponent("work"))
			require.NoError(test, err)
			workDirectory, _ := workChild.GetPair()
			_, removeStatus := workDirectory.VirtualRemove(context.Background(), path.MustNewComponent("compiler"), false, true)
			require.Equal(test, virtual.StatusOK, removeStatus)
			casFileFactory := virtual.NewBlobAccessCASFileFactory(context.Background(), storage.readInfo, mock.NewMockErrorLogger(ctrl))
			evilLeaf := casFileFactory.LookupFile(evilDigest, true, nil)
			var linkAttributes virtual.Attributes
			_, linkStatus := workDirectory.VirtualLink(context.Background(), path.MustNewComponent("compiler"), evilLeaf, 0, &linkAttributes)
			require.Equal(test, virtual.StatusOK, linkStatus)
			// Remove the original blob so that re-materialization could not
			// silently succeed either.
			delete(storage.contents, toolDigest)

			_, err = workspace.Prepare(context.Background(), rootDigest, outputs)
			require.Error(test, err)
			require.Equal(test, codes.FailedPrecondition, status.Code(err))

			// The session must be retired: a subsequent Prepare is rejected.
			_, err = workspace.Prepare(context.Background(), rootDigest, outputs)
			require.Error(test, err)
		})
	}
}

func TestPersistentWorkerWorkspaceVirtualFileQuota(test *testing.T) {
	// Files that were created by an action should no longer count toward
	// the quota once the workspace has been cleaned, as opposed to ones
	// that the compiler stored in its temporary directory.
	storage := newPersistentWorkspaceTestStorage(test)
	allocator := virtual.NewFUSEHandleAllocator(random.FastThreadSafeGenerator)
	setAttributes := func(virtual.AttributesMask, *virtual.Attributes) {}
	symlinks := virtual.NewHandleAllocatingSymlinkFactory(virtual.NewBaseSymlinkFactory(setAttributes), allocator.New(), path.UNIXFormat)
	devices := virtual.NewHandleAllocatingCharacterDeviceFactory(virtual.BaseCharacterDeviceFactory, allocator.New())
	rootDirectory := virtual.NewInMemoryPrepopulatedDirectory(nil, symlinks, nil, allocator, sort.Sort, func(string) bool { return false }, clock.SystemClock, virtual.CaseSensitiveComponentNormalizer, setAttributes, virtual.NoNamedAttributesFactory)
	buildDirectory := builder.NewVirtualBuildDirectory(rootDirectory, storage.fetcher, storage.readInfo, storage.uploader, symlinks, devices, allocator, setAttributes, clock.SystemClock)
	ctrl := gomock.NewController(test)
	basePool := mock.NewMockFilePool(ctrl)
	basePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).DoAndReturn(func(pool.HoleSource, uint64) (filesystem.FileReadWriter, error) {
		file := mock.NewMockFileReadWriter(ctrl)
		file.EXPECT().WriteAt(gomock.Any(), gomock.Any()).DoAndReturn(func(p []byte, offset int64) (int, error) { return len(p), nil }).AnyTimes()
		file.EXPECT().Close().Return(nil)
		return file, nil
	}).Times(2)
	filePool := pool.NewQuotaEnforcingFilePool(basePool, 100, 1000)
	var nextID atomic.Uint64
	workspace, err := builder.NewPersistentWorkerWorkspace(context.Background(), builder.NewSharedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(buildDirectory), &nextID, false), filePool, "work", []string{"work/compiler"}, nil)
	require.NoError(test, err)
	toolFile := &remoteexecution.FileNode{Name: "compiler", Digest: storage.addBytes([]byte("compiler")).GetProto(), IsExecutable: true}
	rootDigest := storage.addDirectory(&remoteexecution.Directory{Directories: []*remoteexecution.DirectoryNode{
		{Name: "work", Digest: storage.addDirectory(&remoteexecution.Directory{Files: []*remoteexecution.FileNode{toolFile}}).GetProto()},
	}})
	lease, err := workspace.Prepare(context.Background(), rootDigest, persistentWorkspaceTestOutputs(test, "work"))
	require.NoError(test, err)
	require.Zero(test, filePool.GetUtilization())

	writeFile := func(sizeBytes int, pathname ...string) {
		directory := rootDirectory
		for _, name := range append([]string{workspace.GetBuildDirectoryPath().GetUNIXString()}, pathname[:len(pathname)-1]...) {
			child, err := directory.LookupChild(path.MustNewComponent(name))
			require.NoError(test, err)
			directory, _ = child.GetPair()
		}
		var attributes virtual.Attributes
		leaf, _, _, openStatus := directory.VirtualOpenChild(context.Background(), path.MustNewComponent(pathname[len(pathname)-1]), virtual.ShareMaskWrite, &virtual.Attributes{}, nil, 0, &attributes)
		require.Equal(test, virtual.StatusOK, openStatus)
		_, writeStatus := leaf.VirtualWrite(context.Background(), make([]byte, sizeBytes), 0)
		require.Equal(test, virtual.StatusOK, writeStatus)
		leaf.VirtualClose(virtual.ShareMaskWrite)
	}
	writeFile(700, "root", "work", "out", "result")
	writeFile(200, "tmp", "cache")
	require.InDelta(test, 0.9, filePool.GetUtilization(), 0.001)
	require.NoError(test, lease.Clean())
	require.InDelta(test, 0.2, filePool.GetUtilization(), 0.001)
	lease.Release()
	require.NoError(test, workspace.Close(context.Background(), func(context.Context) error { return nil }))
	require.Zero(test, filePool.GetUtilization())
}

type persistentWorkspaceHookDirectory struct {
	builder.BuildDirectory
	logger util.ErrorLogger
}

func (directory *persistentWorkspaceHookDirectory) InstallHooks(filePool pool.FilePool, logger util.ErrorLogger) {
	directory.logger = logger
	directory.BuildDirectory.InstallHooks(filePool, logger)
}

func TestPersistentWorkerWorkspaceCancellationAndIdleIOError(test *testing.T) {
	for _, idleError := range []bool{false, true} {
		test.Run(map[bool]string{false: "Cancellation", true: "IdleIOError"}[idleError], func(test *testing.T) {
			storage := newPersistentWorkspaceTestStorage(test)
			rootDirectory, _ := storage.newNativeRoot()
			var nextID atomic.Uint64
			baseCreator := builder.NewSharedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(rootDirectory), &nextID, false)
			directory, buildPath, err := baseCreator.GetBuildDirectory(context.Background(), nil)
			require.NoError(test, err)
			hooks := &persistentWorkspaceHookDirectory{BuildDirectory: directory}
			creator := mock.NewMockBuildDirectoryCreator(gomock.NewController(test))
			creator.EXPECT().GetBuildDirectory(gomock.Any(), nil).Return(hooks, buildPath, nil)
			workspace, err := builder.NewPersistentWorkerWorkspace(context.Background(), creator, pool.EmptyFilePool, "", nil, nil)
			require.NoError(test, err)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			inputDigest := storage.addDirectory(&remoteexecution.Directory{})
			outputs := persistentWorkspaceTestOutputs(test, "")
			lease, err := workspace.Prepare(ctx, inputDigest, outputs)
			require.NoError(test, err)
			if idleError {
				lease.Release()
				hooks.logger.Log(status.Error(codes.DataLoss, "Idle read failed"))
				require.Error(test, workspace.GetIOError())
			} else {
				cancel()
				<-lease.Context.Done()
				lease.Release()
			}
			_, err = workspace.Prepare(context.Background(), inputDigest, outputs)
			require.Error(test, err)
			require.NoError(test, workspace.Close(context.Background(), func(cleanupContext context.Context) error {
				require.NoError(test, cleanupContext.Err())
				return nil
			}))
		})
	}
}
