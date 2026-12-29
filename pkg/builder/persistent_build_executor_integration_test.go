package builder_test

import (
	"context"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/bazelbuild/rules_go/go/runfiles"
	"github.com/buildbarn/bb-remote-execution/internal/mock"
	"github.com/buildbarn/bb-remote-execution/pkg/builder"
	re_cas "github.com/buildbarn/bb-remote-execution/pkg/cas"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-remote-execution/pkg/runner"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestPersistentBuildExecutorGRPCRoundTrip(test *testing.T) {
	markedTool := &remoteexecution.NodeProperties{Properties: []*remoteexecution.NodeProperty{{Name: "bazel_tool_input"}}}
	for _, protocol := range []string{"proto", "json"} {
		test.Run(protocol, func(test *testing.T) {
			testPersistentBuildExecutorGRPCRoundTrip(test, protocol, markedTool)
		})
	}
	// Buck2 doesn't mark the files that belong to the tool.
	test.Run("UnmarkedTool", func(test *testing.T) {
		testPersistentBuildExecutorGRPCRoundTrip(test, "proto", nil)
	})
}

func testPersistentBuildExecutorGRPCRoundTrip(test *testing.T, protocol string, toolProperties *remoteexecution.NodeProperties) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ctrl := gomock.NewController(test)
	digestFunction := digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256)
	var storageLock sync.Mutex
	contents := map[digest.Digest][]byte{}
	addBytes := func(data []byte) *remoteexecution.Digest {
		generator := digestFunction.NewGenerator(int64(len(data)))
		_, err := generator.Write(data)
		require.NoError(test, err)
		blobDigest := generator.Sum()
		storageLock.Lock()
		contents[blobDigest] = data
		storageLock.Unlock()
		return blobDigest.GetProto()
	}
	addMessage := func(message proto.Message) *remoteexecution.Digest {
		data, err := proto.Marshal(message)
		require.NoError(test, err)
		return addBytes(data)
	}
	getBytes := func(blobDigest digest.Digest) ([]byte, bool) {
		storageLock.Lock()
		defer storageLock.Unlock()
		data, ok := contents[blobDigest]
		return data, ok
	}
	readInfo := newPersistentWorkerTestReadInfo(ctrl, getBytes)
	blobUploader := mock.NewMockBlobUploader(ctrl)
	blobUploader.EXPECT().UploadBlob(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, digestFunction digest.Function, blob filesystem.FileReader) (digest.Digest, error) {
		blobDigest, data, err := readPersistentWorkerTestBlob(digestFunction, blob)
		if err == nil {
			storageLock.Lock()
			contents[blobDigest] = data
			storageLock.Unlock()
		}
		return blobDigest, err
	}).AnyTimes()
	directoryPath := test.TempDir()
	directory, err := filesystem.NewLocalDirectory(path.LocalFormat.NewParser(directoryPath))
	require.NoError(test, err)
	defer directory.Close()
	directoryBuilder, walker := path.EmptyBuilder.Join(path.VoidScopeWalker)
	require.NoError(test, path.Resolve(path.LocalFormat.NewParser(directoryPath), walker))
	persistentRunner := runner.NewPersistentRunner(ctx, directory, directoryBuilder, runner.NewPlainCommandCreator(&syscall.SysProcAttr{}), true, 1024*1024, 0, nil)
	defer persistentRunner.Close()
	listener := bufconn.Listen(1024 * 1024)
	defer listener.Close()
	server := grpc.NewServer()
	runner_pb.RegisterPersistentRunnerServer(server, persistentRunner)
	defer server.Stop()
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	connection, err := grpc.NewClient(
		"passthrough:///persistent-runner",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) { return listener.DialContext(ctx) }),
	)
	require.NoError(test, err)
	defer connection.Close()
	directoryFetcher := re_cas.NewCASDirectoryFetcher(cas.NewMessageReader[remoteexecution.Directory](readInfo, 1024*1024), nil, 1024*1024, 1024*1024)
	buildDirectory := builder.NewNaiveBuildDirectory(directory, directoryFetcher, re_cas.NewCASFileFetcher(readInfo), semaphore.NewWeighted(4), blobUploader)
	var nextID atomic.Uint64
	buildDirectoryCreator := builder.NewSharedBuildDirectoryCreator(builder.NewRootBuildDirectoryCreator(buildDirectory), &nextID, false)
	sessionPool := builder.NewPersistentWorkerSessionPool(ctx, builder.NewPersistentRunnerClient(connection), clock.SystemClock, time.Second, 0,
		[]builder.PersistentWorkerSessionResources{{
			BuildDirectoryCreator: buildDirectoryCreator,
			ReadInfo:              readInfo,
			BlobUploader:          blobUploader,
			Flush:                 func(ctx context.Context) error { return nil },
			FilePool:              pool.EmptyFilePool,
			Clock:                 clock.SystemClock,
		}})
	executor := builder.NewPersistentBuildExecutor(mock.NewMockBuildExecutor(ctrl),
		cas.NewMessageReader[remoteexecution.Command](readInfo, 1024*1024), directoryFetcher,
		buildDirectoryCreator, sessionPool, time.Second, nil, nil, false, 1000)
	defer func() { require.NoError(test, executor.Close(context.Background())) }()
	executable, err := runfiles.Rlocation(os.Getenv("FAKE_WORKER_BINARY"))
	require.NoError(test, err)
	compilerName := "compiler" + filepath.Ext(executable)
	compiler, err := os.ReadFile(executable)
	require.NoError(test, err)
	compilerDigest := addBytes(compiler)
	checkOutput := func(result *remoteexecution.ActionResult, expected string) {
		test.Helper()
		require.Len(test, result.OutputFiles, 1)
		outputDigest, err := digestFunction.NewDigestFromProto(result.OutputFiles[0].Digest)
		require.NoError(test, err)
		output, ok := getBytes(outputDigest)
		require.True(test, ok)
		require.Equal(test, expected, string(output))
	}
	type actionStep struct {
		source             string
		version            string
		reuse              bool
		fail               bool
		changedEnvironment bool
	}
	steps := []actionStep{
		{source: "first"},
		{source: "second", reuse: true},
		{source: "failure", reuse: true, fail: true},
		{source: "recovered", reuse: true},
		{source: "different environment", changedEnvironment: true},
	}
	mode := protocol
	if toolProperties == nil {
		mode = "buck2"
		for i := range steps {
			steps[i].version = "v1"
		}
		// Only the target of the symlink changes. Buck2's worker key
		// covers both regular files and ignores the link selecting one.
		retargeted := steps[len(steps)-1]
		retargeted.version = "v2"
		steps = append(steps, retargeted)
	}
	var previousWorkerID uuid.UUID
	for _, step := range steps {
		arguments := "source\nout/result\n"
		if step.fail {
			arguments = "missing\nout/result\n"
		}
		inputDirectory := &remoteexecution.Directory{Files: []*remoteexecution.FileNode{
			{Name: "args", Digest: addBytes([]byte(arguments))},
			{
				Name: compilerName, Digest: compilerDigest, IsExecutable: true,
				NodeProperties: toolProperties,
			},
			{Name: "source", Digest: addBytes([]byte(step.source))},
		}}
		command := &remoteexecution.Command{Arguments: []string{"./" + compilerName, "--mode=" + mode, "@args"}, WorkingDirectory: "work", OutputPaths: []string{"out/result"}}
		expectedOutput := strings.ToUpper(step.source)
		if toolProperties == nil {
			inputDirectory.Files = append(inputDirectory.Files,
				&remoteexecution.FileNode{Name: "v1", Digest: addBytes([]byte("v1"))},
				&remoteexecution.FileNode{Name: "v2", Digest: addBytes([]byte("v2"))})
			inputDirectory.Symlinks = []*remoteexecution.SymlinkNode{{Name: "current", Target: step.version}}
			scratch := "scratch-" + step.source
			inputDirectory.Directories = []*remoteexecution.DirectoryNode{{Name: scratch, Digest: addMessage(&remoteexecution.Directory{})}}
			command.EnvironmentVariables = []*remoteexecution.Command_EnvironmentVariable{{Name: "BUCK_SCRATCH_PATH", Value: scratch}}
			expectedOutput = step.version + ":" + expectedOutput
		}
		if step.changedEnvironment {
			command.EnvironmentVariables = append(command.EnvironmentVariables, &remoteexecution.Command_EnvironmentVariable{Name: "CHANGED", Value: "true"})
		}
		action := &remoteexecution.Action{
			CommandDigest: addMessage(command),
			InputRootDigest: addMessage(&remoteexecution.Directory{Directories: []*remoteexecution.DirectoryNode{
				{Name: "work", Digest: addMessage(inputDirectory)},
			}}),
			Timeout: durationpb.New(10 * time.Second),
			Platform: &remoteexecution.Platform{Properties: []*remoteexecution.Platform_Property{
				{Name: "persistentWorkerKey", Value: "fake-compiler"},
				{Name: "persistentWorkerProtocol", Value: protocol},
			}},
		}
		actionContext, cancelAction := context.WithCancel(ctx)
		updates := make(chan *remoteworker.CurrentState_Executing, 10)
		request := &remoteworker.DesiredState_Executing{Action: action, ActionDigest: addMessage(action)}
		var actionExecutor builder.BuildExecutor = executor
		if step.version == "v2" {
			actionDigest, err := digestFunction.NewDigestFromProto(request.ActionDigest)
			require.NoError(test, err)
			cache := mock.NewMockBlobAccess[*remoteexecution.ActionResult](ctrl)
			cache.EXPECT().Put(gomock.Any(), actionDigest, gomock.Any()).Do(func(_ context.Context, _ digest.Digest, result *remoteexecution.ActionResult) {
				checkOutput(result, expectedOutput)
			})
			actionExecutor = builder.NewCachingBuildExecutor(executor, mock.NewMockProtoPutter(ctrl), cache, &url.URL{})
		}
		response := actionExecutor.Execute(actionContext, pool.EmptyFilePool, nil, digestFunction, request, updates)
		cancelAction()
		require.NoError(test, status.ErrorProto(response.Status))
		diagnosticsDigest, err := digestFunction.NewDigestFromProto(response.Result.StderrDigest)
		require.NoError(test, err)
		diagnostics, ok := getBytes(diagnosticsDigest)
		require.True(test, ok)
		workerIDString, _, _ := strings.Cut(string(diagnostics), "\n")
		workerID, err := uuid.Parse(workerIDString)
		require.NoError(test, err)
		if step.reuse {
			require.Equal(test, previousWorkerID, workerID)
		} else {
			require.NotEqual(test, previousWorkerID, workerID)
		}
		previousWorkerID = workerID
		if step.fail {
			require.Equal(test, int32(1), response.Result.ExitCode)
			require.Empty(test, response.Result.OutputFiles)
		} else {
			require.Equal(test, int32(0), response.Result.ExitCode)
			checkOutput(response.Result, expectedOutput)
		}
	}
	require.NoError(test, executor.Close(context.Background()))
	children, err := os.ReadDir(directoryPath)
	require.NoError(test, err)
	require.Empty(test, children)
	server.Stop()
	require.NoError(test, <-serveDone)
}
