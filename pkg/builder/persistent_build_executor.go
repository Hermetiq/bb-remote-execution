package builder

import (
	"context"
	"log"
	"math"
	"sync"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	re_cas "github.com/buildbarn/bb-remote-execution/pkg/cas"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/access"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/remoteworker"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/resourceusage"
	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	worker_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/worker"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/cas/reader"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/google/uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
)

var persistentWorkerScratchDirectoryComponent = path.MustNewComponent(".bb_worker_scratch")

// PersistentBuildExecutor executes eligible actions in persistent worker
// sessions, delegating other actions to an ordinary BuildExecutor. Each
// instance belongs to one execution slot. Sessions are obtained from a pool
// that is shared with the other slots of the same runner.
type PersistentBuildExecutor struct {
	ordinary                       BuildExecutor
	commandReader                  reader.Reader[*remoteexecution.Command]
	directoryFetcher               re_cas.DirectoryFetcher
	buildDirectoryCreator          BuildDirectoryCreator
	sessionPool                    *PersistentWorkerSessionPool
	maximumWritableFileUploadDelay time.Duration
	inputRootCharacterDevices      map[path.Component]filesystem.DeviceNumber
	environmentVariables           map[string]string
	forceUploadTreesAndDirectories bool
	maximumInputFileCount          uint64

	lock   sync.Mutex
	closed bool
}

// NewPersistentBuildExecutor creates an executor for one slot. The session
// pool provides access to the runner's persistent workers. The directory
// creator is only used to check that the runner can access directories
// created by this slot. Actions whose input root contains more than
// maximumInputFileCount files are delegated to the ordinary BuildExecutor.
// The caller must cancel and join active execution before Close.
func NewPersistentBuildExecutor(ordinary BuildExecutor, commandReader reader.Reader[*remoteexecution.Command], directoryFetcher re_cas.DirectoryFetcher, buildDirectoryCreator BuildDirectoryCreator, sessionPool *PersistentWorkerSessionPool, maximumWritableFileUploadDelay time.Duration, inputRootCharacterDevices map[path.Component]filesystem.DeviceNumber, environmentVariables map[string]string, forceUploadTreesAndDirectories bool, maximumInputFileCount uint64) *PersistentBuildExecutor {
	sessionPool.addUser()
	return &PersistentBuildExecutor{
		ordinary:                       ordinary,
		commandReader:                  commandReader,
		directoryFetcher:               directoryFetcher,
		buildDirectoryCreator:          buildDirectoryCreator,
		sessionPool:                    sessionPool,
		maximumWritableFileUploadDelay: maximumWritableFileUploadDelay,
		inputRootCharacterDevices:      inputRootCharacterDevices,
		environmentVariables:           environmentVariables,
		forceUploadTreesAndDirectories: forceUploadTreesAndDirectories,
		maximumInputFileCount:          maximumInputFileCount,
	}
}

// CheckReadiness verifies both execution paths and shared-directory access.
// Sessions that became unusable are retired. The slot is ready as long as
// the pool has a session that it can use.
func (executor *PersistentBuildExecutor) CheckReadiness(ctx context.Context) error {
	if !executor.lock.TryLock() {
		return status.Error(codes.FailedPrecondition, "Persistent build executor is busy")
	}
	defer executor.lock.Unlock()
	if err := executor.checkAvailability(ctx); err != nil {
		return err
	}
	if err := executor.sessionPool.checkReadiness(ctx); err != nil {
		return err
	}
	if err := executor.ordinary.CheckReadiness(ctx); err != nil {
		return err
	}
	directory, directoryPath, err := executor.buildDirectoryCreator.GetBuildDirectory(ctx, nil)
	if err != nil {
		return err
	}
	if err := directory.Mkdir(checkReadinessComponent, 0o777); err != nil {
		directory.Close()
		return err
	}
	_, readinessError := executor.sessionPool.runner.CheckReadiness(ctx, &runner_pb.CheckReadinessRequest{
		Path: directoryPath.Append(checkReadinessComponent).GetUNIXString(),
	})
	closeError := directory.Close()
	if readinessError != nil {
		return readinessError
	}
	return closeError
}

func (executor *PersistentBuildExecutor) checkAvailability(ctx context.Context) error {
	if executor.closed || executor.sessionPool.lifetimeContext.Err() != nil {
		return status.Error(codes.Unavailable, "Persistent build executor is shutting down")
	}
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	return nil
}

// Execute prepares and runs one action, reusing a compatible session when
// possible. Fallback is permitted only before persistent dispatch. Requests
// are only retried if the runner reports that the compiler had already
// exited, meaning that the request was never sent to it. The per-action
// pool and monitor are forwarded only to ordinary execution, not retained
// by persistent filesystem nodes.
func (executor *PersistentBuildExecutor) Execute(ctx context.Context, filePool pool.FilePool, monitor access.UnreadDirectoryMonitor, digestFunction digest.Function, request *remoteworker.DesiredState_Executing, executionStateUpdates chan<- *remoteworker.CurrentState_Executing) *remoteexecution.ExecuteResponse {
	response := NewDefaultExecuteResponse(request)
	if !executor.lock.TryLock() {
		attachErrorToExecuteResponse(response, status.Error(codes.FailedPrecondition, "Persistent build executor is busy"))
		return response
	}
	defer executor.lock.Unlock()
	if err := executor.checkAvailability(ctx); err != nil {
		attachErrorToExecuteResponse(response, err)
		return response
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopLifetimeWatch := context.AfterFunc(executor.sessionPool.lifetimeContext, cancel)
	defer stopLifetimeWatch()
	action := request.Action
	if action == nil {
		attachErrorToExecuteResponse(response, status.Error(codes.InvalidArgument, "Request does not contain an action"))
		return response
	}
	command, err := readCommand(ctx, executor.commandReader, digestFunction, action.CommandDigest)
	if err != nil {
		attachErrorToExecuteResponse(response, err)
		return response
	}
	platform, isPersistentWorkerRequested, err := getPersistentWorkerPlatform(action, command)
	if err != nil {
		attachErrorToExecuteResponse(response, err)
		return response
	}
	if platform == nil {
		if isPersistentWorkerRequested {
			persistentWorkerActionsUnsupported.Inc()
		}
		return executor.ordinary.Execute(ctx, filePool, monitor, digestFunction, request, executionStateUpdates)
	}
	if err := action.Timeout.CheckValid(); err != nil {
		attachErrorToExecuteResponse(response, util.StatusWrapWithCode(err, codes.InvalidArgument, "Invalid execution timeout"))
		return response
	}
	if _, err := digestFunction.NewDigestFromProto(request.ActionDigest); err != nil {
		attachErrorToExecuteResponse(response, util.StatusWrap(err, "Failed to extract digest for action"))
		return response
	}
	inputRootDigest, err := digestFunction.NewDigestFromProto(action.InputRootDigest)
	if err != nil {
		attachErrorToExecuteResponse(response, util.StatusWrap(err, "Failed to extract digest for input root"))
		return response
	}
	inputs, err := readPersistentWorkerInputs(ctx, executor.directoryFetcher, inputRootDigest, executor.maximumInputFileCount)
	if err == errTooManyPersistentWorkerInputs {
		persistentWorkerActionsTooManyInputFiles.Inc()
		return executor.ordinary.Execute(ctx, filePool, monitor, digestFunction, request, executionStateUpdates)
	}
	if err != nil {
		attachErrorToExecuteResponse(response, err)
		return response
	}
	outputHierarchy, err := NewOutputHierarchy(command)
	if err != nil {
		attachErrorToExecuteResponse(response, err)
		return response
	}
	// Keep scratch files out of declared outputs, including uploads of
	// the entire input root.
	if len(outputHierarchy.rootsToUpload) > 0 ||
		outputHierarchy.root.pathsToUpload[persistentWorkerScratchDirectoryComponent] != nil ||
		outputHierarchy.root.subdirectories[persistentWorkerScratchDirectoryComponent] != nil {
		inputs.scratchPathOccupied = true
	}
	prepared, err := newPersistentWorkerCommand(platform, command, digestFunction, inputs, getCommandEnvironmentVariables(command, executor.environmentVariables))
	if err != nil {
		attachErrorToExecuteResponse(response, err)
		return response
	}
	session, err := executor.sessionPool.acquire(ctx, prepared.CompatibilityKey)
	if err != nil {
		attachErrorToExecuteResponse(response, err)
		return response
	}
	defer func() {
		executor.sessionPool.release(session)
		executor.sessionPool.enforceMemoryLimit(ctx)
	}()
	if session.workspace == nil {
		session.workspace, err = NewPersistentWorkerWorkspace(executor.sessionPool.lifetimeContext, session.BuildDirectoryCreator, session.FilePool, prepared.WorkingDirectory, prepared.toolInputPaths, executor.inputRootCharacterDevices)
		if err != nil {
			attachErrorToExecuteResponse(response, err)
			return response
		}
		session.compatibilityKey = prepared.CompatibilityKey
	}

	var lease *PersistentWorkerWorkspaceLease
	retire := true
	retireReason := persistentWorkerStopReasonFailed
	cleanupFailed := false
	defer func() {
		if ioError := session.workspace.GetIOError(); ioError != nil {
			attachErrorToExecuteResponse(response, util.StatusWrap(ioError, "I/O error while running command"))
		}
		if lease != nil {
			if err := lease.Context.Err(); err != nil {
				attachErrorToExecuteResponse(response, status.FromContextError(err).Err())
			}
		}
		if status.ErrorProto(response.Status) != nil {
			retire = true
		}
		// Outputs are written to the session's own storage client, not
		// the slot's. Flush them before another slot can use the
		// session, even if the action failed. There is no need to stop
		// the compiler if storage is unavailable.
		if err := session.Flush(ctx); err != nil {
			attachFlushErrorToExecuteResponse(response, err)
		}
		if !retire {
			// Free up space now, instead of when the session is used
			// again. If this reveals that the session can't be used
			// again, the results of this action are still valid.
			if err := lease.Clean(); err != nil {
				log.Printf("Stopping persistent worker, as its workspace could not be cleaned: %s", err)
				retire = true
			} else if getUtilization := session.GetFilePoolUtilization; getUtilization != nil && getUtilization() > maximumIdleFilePoolUtilization {
				retire = true
				retireReason = persistentWorkerStopReasonFileQuota
			}
		}
		if lease != nil {
			lease.Release()
		}
		if retire || session.workspace.context.Err() != nil {
			session.retiring = true
			if !cleanupFailed {
				if err := session.retireWithTimeout(ctx, retireReason); err != nil {
					if status.ErrorProto(response.Status) != nil {
						attachErrorToExecuteResponse(response, err)
					} else {
						// The session remains unusable until
						// stopping it succeeds. The results of
						// this action are not affected.
						log.Printf("Failed to stop persistent worker: %s", err)
					}
				}
			}
		}
	}()
	executionStateUpdates <- &remoteworker.CurrentState_Executing{
		ActionDigest: request.ActionDigest,
		ExecutionState: &remoteworker.CurrentState_Executing_FetchingInputs{
			FetchingInputs: &emptypb.Empty{},
		},
	}
	if len(prepared.toolInputPaths) > 0 {
		lease, err = session.workspace.Prepare(ctx, inputRootDigest, outputHierarchy)
	} else {
		lease, err = session.workspace.PrepareWithUnmarkedTools(ctx, inputRootDigest, inputs.files, outputHierarchy)
	}
	if err != nil {
		attachErrorToExecuteResponse(response, err)
		return response
	}
	if prepared.createScratch {
		// The workspace preserves only input files and their ancestors.
		// Its normal cleanup removes the directory after each request.
		if err := lease.InputRootDirectory.Mkdir(persistentWorkerScratchDirectoryComponent, 0o777); err != nil {
			attachErrorToExecuteResponse(response, util.StatusWrap(err, "Failed to create persistent worker scratch directory"))
			return response
		}
	}
	executionStateUpdates <- &remoteworker.CurrentState_Executing{
		ActionDigest: request.ActionDigest,
		ExecutionState: &remoteworker.CurrentState_Executing_Running{
			Running: &emptypb.Empty{},
		},
	}
	executionContext, cancelExecution := session.Clock.NewContextWithTimeout(lease.Context, action.Timeout.AsDuration())
	workResponse, runResponse, executionError := executor.executeInSession(executionContext, session, prepared, inputs.files, digestFunction)
	if executionError == nil && executionContext.Err() != nil {
		executionError = status.FromContextError(executionContext.Err()).Err()
	}
	cancelExecution()
	<-executionContext.Done()
	resourceUsage := runResponse.GetResourceUsage()
	if message, err := anypb.New(&resourceusage.PersistentWorkerResourceUsage{RequestsCount: session.requestsCount}); err == nil {
		resourceUsage = append(resourceUsage, message)
	}
	attachExecutionResult(executionContext, response, workResponse.GetExitCode(), resourceUsage, executionError, session.workspace.GetIOError())
	if executionError != nil || session.workspace.context.Err() != nil {
		cleanupContext, cancelCleanup := context.WithTimeout(context.WithoutCancel(ctx), executor.sessionPool.sessionCleanupTimeout)
		err := session.stopProcess(cleanupContext, persistentWorkerStopReasonFailed)
		cancelCleanup()
		if err != nil {
			cleanupFailed = true
			attachErrorToExecuteResponse(response, err)
			return response
		}
	} else {
		retire = false
		session.setMemorySize(runResponse.GetUnreclaimableMemorySizeBytes())
	}
	executionStateUpdates <- &remoteworker.CurrentState_Executing{
		ActionDigest: request.ActionDigest,
		ExecutionState: &remoteworker.CurrentState_Executing_UploadingOutputs{
			UploadingOutputs: &emptypb.Empty{},
		},
	}
	if output := workResponse.GetOutput(); output != "" {
		if outputDigest, err := session.BlobUploader.UploadBlob(ctx, digestFunction, re_cas.ByteSliceFileReader(output)); err != nil {
			attachErrorToExecuteResponse(response, util.StatusWrap(err, "Failed to store persistent worker diagnostics"))
		} else {
			response.Result.StderrDigest = outputDigest.GetProto()
		}
	}
	uploadContext, cancelUpload := session.Clock.NewContextWithTimeout(ctx, executor.maximumWritableFileUploadDelay)
	defer cancelUpload()
	uploadOutputPathsAndLogs(ctx, lease.BuildDirectory, lease.InputRootDirectory, outputHierarchy, session.BlobUploader, digestFunction, uploadContext.Done(), response, executor.forceUploadTreesAndDirectories)
	return response
}

// getPersistentWorkerPlatform returns the platform of an action if it can
// be executed by a persistent worker. The second return value is set if the
// client permits this, regardless of whether it is supported.
func getPersistentWorkerPlatform(action *remoteexecution.Action, command *remoteexecution.Command) (*remoteexecution.Platform, bool, error) {
	platform := action.GetPlatform()
	if platform == nil {
		platform = command.GetPlatform()
	}
	properties := map[string]string{}
	for _, property := range platform.GetProperties() {
		if property.GetName() == "persistentWorkerKey" || property.GetName() == "persistentWorkerProtocol" {
			if _, ok := properties[property.Name]; ok {
				return nil, false, status.Errorf(codes.InvalidArgument, "Duplicate platform property %q", property.Name)
			}
			properties[property.Name] = property.Value
		}
	}
	if properties["persistentWorkerKey"] == "" {
		return nil, false, nil
	}
	if _, ok := getPersistentWorkerProtocol(platform); !ok {
		return nil, true, nil
	}
	return platform, true, nil
}

// createProcess starts a compiler in the session's workspace, if it doesn't
// have one already.
func (executor *PersistentBuildExecutor) createProcess(ctx context.Context, session *persistentWorkerSession, prepared *PersistentWorkerCommand) error {
	if session.sessionID != "" {
		return nil
	}
	sessionID, err := uuid.NewRandom()
	if err != nil {
		return util.StatusWrapWithCode(err, codes.Internal, "Failed to generate session ID")
	}
	directoryPath := session.workspace.GetBuildDirectoryPath()
	session.setProcess(sessionID.String())
	created, err := executor.sessionPool.runner.CreateSession(ctx, &runner_pb.CreateSessionRequest{
		Arguments:            prepared.Arguments,
		EnvironmentVariables: prepared.EnvironmentVariables,
		WorkingDirectory:     prepared.WorkingDirectory,
		InputRootDirectory:   directoryPath.Append(inputRootDirectoryComponent).GetUNIXString(),
		TemporaryDirectory:   directoryPath.Append(temporaryDirectoryComponent).GetUNIXString(),
		ProcessStderrPath:    directoryPath.Append(persistentWorkerSessionLogsComponent).Append(stderrComponent).GetUNIXString(),
		ServerLogsDirectory:  directoryPath.Append(persistentWorkerSessionLogsComponent).GetUNIXString(),
		SessionId:            session.sessionID,
		Protocol:             prepared.Protocol,
	})
	if err != nil {
		// Unless the runner confirmed that no process was started,
		// retain the session ID, so that stopProcess() stops it.
		for _, detail := range status.Convert(err).Details() {
			if _, ok := detail.(*runner_pb.CreateSessionFailure); ok {
				session.forgetProcess()
				break
			}
		}
		return err
	}
	if created.GetSessionId() == "" {
		return status.Error(codes.DataLoss, "Persistent runner returned no session ID")
	}
	session.sessionID = created.SessionId
	executor.sessionPool.addLease(created.SessionId, created.LeaseDuration.AsDuration())
	return nil
}

// readPersistentWorkerArgumentsFile reads a file containing arguments of
// the request. If it's absent, the client is told to upload it again.
func readPersistentWorkerArgumentsFile(ctx context.Context, readInfo cas.ReadInfo, fileDigest digest.Digest) ([]byte, error) {
	cdcParameters, err := readInfo.CDCParametersFetcher.FetchCDCParameters(ctx, fileDigest.GetInstanceName())
	if err != nil {
		return nil, util.StatusWrap(err, "Failed to fetch CDC parameters")
	}
	data, err := cas.GetBytes(ctx, readInfo.ChunkBytesReader, readInfo.ChunkMappingFetcher, cdcParameters, fileDigest, math.MaxInt64)
	if err != nil {
		return nil, re_cas.FailedPreconditionOnMissingBlob(fileDigest, err)
	}
	return data, nil
}

func (executor *PersistentBuildExecutor) executeInSession(ctx context.Context, session *persistentWorkerSession, prepared *PersistentWorkerCommand, inputs map[string]*remoteexecution.FileNode, digestFunction digest.Function) (*worker_pb.WorkResponse, *runner_pb.ExecuteInPersistentWorkerResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, status.FromContextError(err).Err()
	}
	mayBeStale := session.sessionID != ""
	if err := executor.createProcess(ctx, session, prepared); err != nil {
		persistentWorkerActionsFailedToStart.Inc()
		return nil, nil, err
	}
	request, err := prepared.NewExecuteInPersistentWorkerRequest(ctx, session.sessionID, func(ctx context.Context, name string) ([]byte, error) {
		fileDigest, err := digestFunction.NewDigestFromProto(inputs[name].GetDigest())
		if err != nil {
			return nil, err
		}
		return readPersistentWorkerArgumentsFile(ctx, session.ReadInfo, fileDigest)
	})
	if err != nil {
		return nil, nil, err
	}
	session.requestsCount++
	response, err := executor.sessionPool.runner.ExecuteInPersistentWorker(ctx, request)
	if !mayBeStale {
		persistentWorkerActionsStarted.Inc()
	} else if status.Code(err) != codes.NotFound {
		persistentWorkerActionsReused.Inc()
	} else {
		// The compiler exited while the session was idle (e.g., because
		// it ran out of memory). The runner guarantees that nothing was
		// sent to it, so it's safe to start a new compiler and send the
		// request again. Only do this for sessions that were retained
		// from a previous action, so that compilers that are unable to
		// start still cause the action to fail.
		session.forgetProcess()
		persistentWorkerProcessesStoppedTotal.WithLabelValues(string(persistentWorkerStopReasonExited)).Inc()
		if err := session.workspace.ResetProcessState(); err != nil {
			return nil, nil, util.StatusWrap(err, "Failed to reset workspace of persistent worker that exited")
		}
		if err := executor.createProcess(ctx, session, prepared); err != nil {
			persistentWorkerActionsFailedToStart.Inc()
			return nil, nil, err
		}
		persistentWorkerActionsRestarted.Inc()
		request.SessionId = session.sessionID
		session.requestsCount++
		response, err = executor.sessionPool.runner.ExecuteInPersistentWorker(ctx, request)
	}
	if err != nil {
		return nil, response, err
	}
	workResponse, err := DecodePersistentWorkerResponse(response, prepared.Protocol)
	return workResponse, response, err
}

// Close prevents further execution. Once all executors using the session
// pool have been closed, the sessions in the pool are retired. It rejects
// active operations and may be retried after cleanup failure. The caller
// must provide an independent cleanup context; the session cleanup timeout
// also bounds this operation.
func (executor *PersistentBuildExecutor) Close(ctx context.Context) error {
	if !executor.lock.TryLock() {
		return status.Error(codes.FailedPrecondition, "Persistent build executor is busy")
	}
	defer executor.lock.Unlock()
	if !executor.closed {
		executor.closed = true
		executor.sessionPool.removeUser()
	}
	return executor.sessionPool.close(ctx)
}
