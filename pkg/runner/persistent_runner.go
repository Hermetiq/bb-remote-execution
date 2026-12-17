package runner

import (
	"context"
	"errors"
	"io"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/buildbarn/bb-remote-execution/pkg/cleaner"
	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/google/uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

type persistentRunnerSession struct {
	process    *PersistentWorkerProcess
	stderrPath string
	logExit    func()
	// Expiration of the session's lease. These are only set if the
	// runner uses leases. The timer is not stopped while the session
	// is busy or gets renewed. It is rescheduled when it fires early.
	leaseTimer      *time.Timer
	leaseExpiration time.Time

	busy    bool
	closing bool
	done    chan struct{}
	err     error
}

// closedSessionIDRetention is the amount of time a runner remembers that a
// session was closed before the request to create it arrived.
const closedSessionIDRetention = time.Minute

var persistentWorkerAdapterFactories = map[runner_pb.CreateSessionRequest_Protocol]PersistentWorkerAdapterFactory{
	runner_pb.CreateSessionRequest_PROTO: NewProtoPersistentWorkerAdapter,
	runner_pb.CreateSessionRequest_JSON:  NewJSONPersistentWorkerAdapter,
}

// persistentRunnerSessionCreation is a call to CreateSession that is in
// progress.
type persistentRunnerSessionCreation struct {
	cancel context.CancelFunc
	done   chan struct{}
	// Set if creation failed, but the compiler could not be stopped.
	err error
}

// PersistentRunner implements the runner session service using retained
// compiler processes on the local system.
type PersistentRunner struct {
	localRunner                  *localRunner
	lifetimeContext              context.Context
	cancel                       context.CancelFunc
	maximumWorkResponseSizeBytes uint64
	sessionLeaseDuration         time.Duration
	idleInvoker                  *cleaner.IdleInvoker
	lock                         sync.Mutex
	sessions                     map[string]*persistentRunnerSession
	creations                    map[string]*persistentRunnerSessionCreation
	closedSessionIDs             map[string]struct{}
	closed                       bool
	operations                   sync.WaitGroup
	closeOnce                    sync.Once
	closeError                   error
}

// NewPersistentRunner creates a runner that retains compiler processes
// across execution requests. The provided context controls the lifetime
// of the runner, not an individual request. Cancelling it initiates
// shutdown. Close waits for shutdown to complete.
//
// The caller retains ownership of the build directory and must close
// the runner before closing the directory. When provided, idleInvoker
// must also be used by ordinary execution on this runner. Each session
// holds a reference until its process has been reaped.
//
// If sessionLeaseDuration is positive, sessions that are neither used nor
// renewed for that amount of time are closed. This cleans up compilers
// whose bb_worker disappeared without closing its sessions.
func NewPersistentRunner(ctx context.Context, buildDirectory filesystem.Directory, buildDirectoryPath *path.Builder, commandCreator CommandCreator, setTmpdirEnvironmentVariable bool, maximumWorkResponseSizeBytes uint64, sessionLeaseDuration time.Duration, idleInvoker *cleaner.IdleInvoker) *PersistentRunner {
	lifetimeContext, cancel := context.WithCancel(ctx)
	server := &PersistentRunner{
		localRunner: &localRunner{
			buildDirectory:               buildDirectory,
			buildDirectoryPath:           buildDirectoryPath,
			commandCreator:               commandCreator,
			setTmpdirEnvironmentVariable: setTmpdirEnvironmentVariable,
		},
		lifetimeContext:              lifetimeContext,
		cancel:                       cancel,
		maximumWorkResponseSizeBytes: maximumWorkResponseSizeBytes,
		sessionLeaseDuration:         sessionLeaseDuration,
		idleInvoker:                  idleInvoker,
		sessions:                     map[string]*persistentRunnerSession{},
		creations:                    map[string]*persistentRunnerSessionCreation{},
		closedSessionIDs:             map[string]struct{}{},
	}
	context.AfterFunc(lifetimeContext, func() { server.Close() })
	return server
}

// CheckReadiness checks that the runner is accepting sessions.
func (server *PersistentRunner) CheckReadiness(ctx context.Context, request *runner_pb.CheckReadinessRequest) (response *emptypb.Empty, returnError error) {
	if server.lifetimeContext.Err() != nil {
		return nil, status.Error(codes.Unavailable, "Persistent runner is shutting down")
	}
	if server.idleInvoker != nil {
		if err := server.idleInvoker.Acquire(ctx); err != nil {
			return nil, err
		}
		defer func() { returnError = errors.Join(returnError, server.releaseCleaner()) }()
	}
	return server.localRunner.CheckReadiness(ctx, request)
}

// CreateSession starts a compiler process and returns its session ID.
// The request context can cancel startup, but a successfully created
// session remains alive independently of that context. Confirmed startup
// failures carry a CreateSessionFailure detail once cleanup has completed.
func (server *PersistentRunner) CreateSession(ctx context.Context, request *runner_pb.CreateSessionRequest) (response *runner_pb.CreateSessionResponse, returnError error) {
	creationStopped := true
	defer func() {
		if returnError != nil && creationStopped {
			returnError = confirmedSessionCreationFailure(returnError)
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	adapterFactory, ok := persistentWorkerAdapterFactories[request.GetProtocol()]
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "Unsupported persistent worker protocol %s", request.GetProtocol())
	}
	sessionID := request.GetSessionId()
	if sessionID == "" {
		generatedID, err := uuid.NewRandom()
		if err != nil {
			return nil, util.StatusWrapWithCode(err, codes.Internal, "Failed to generate session ID")
		}
		sessionID = generatedID.String()
	}

	sessionContext, cancelSession := context.WithCancel(server.lifetimeContext)
	retained := false
	defer func() {
		if !retained {
			cancelSession()
		}
	}()
	creation := &persistentRunnerSessionCreation{
		cancel: cancelSession,
		done:   make(chan struct{}),
	}
	server.lock.Lock()
	if server.closed {
		server.lock.Unlock()
		return nil, status.Error(codes.Unavailable, "Persistent runner is shutting down")
	}
	if _, ok := server.closedSessionIDs[sessionID]; ok {
		server.lock.Unlock()
		return nil, status.Error(codes.Canceled, "Persistent worker session was closed before it was created")
	}
	if server.sessions[sessionID] != nil || server.creations[sessionID] != nil {
		server.lock.Unlock()
		creationStopped = false
		return nil, status.Error(codes.AlreadyExists, "Persistent worker session already exists")
	}
	server.creations[sessionID] = creation
	server.operations.Add(1)
	server.lock.Unlock()
	defer server.operations.Done()
	defer func() {
		server.lock.Lock()
		if retained || creationStopped {
			delete(server.creations, sessionID)
		} else {
			creation.err = returnError
		}
		server.lock.Unlock()
		close(creation.done)
	}()
	stopCancellation := context.AfterFunc(ctx, cancelSession)
	defer stopCancellation()
	if server.idleInvoker != nil {
		if err := server.idleInvoker.Acquire(sessionContext); err != nil {
			return nil, err
		}
		defer func() {
			if !retained {
				returnError = errors.Join(returnError, server.releaseCleaner())
			}
		}()
	}
	environmentVariables := make(map[string]*runner_pb.StringTemplate, len(request.GetEnvironmentVariables()))
	for name, value := range request.GetEnvironmentVariables() {
		environmentVariables[name] = NewPlainStringTemplate(value)
	}
	command, err := server.localRunner.createCommand(sessionContext, &runner_pb.RunRequest{
		Arguments:            NewPlainStringTemplates(request.GetArguments()),
		EnvironmentVariables: environmentVariables,
		WorkingDirectory:     request.GetWorkingDirectory(),
		InputRootDirectory:   request.GetInputRootDirectory(),
		TemporaryDirectory:   request.GetTemporaryDirectory(),
	})
	if err != nil {
		return nil, err
	}
	stderr, err := server.localRunner.openLog(request.GetProcessStderrPath())
	if err != nil {
		return nil, util.StatusWrap(err, "Failed to open persistent worker stderr")
	}
	command.Stderr = stderr
	process, err := StartPersistentWorkerProcess(command, adapterFactory, server.maximumWorkResponseSizeBytes)
	stderr.Close()
	if err != nil {
		return nil, util.StatusWrapWithCode(err, codes.Internal, "Failed to start persistent worker")
	}
	creationStopped = false
	defer func() {
		if !retained {
			err := process.Close()
			creationStopped = err == nil
			returnError = errors.Join(returnError, err)
			if creationStopped {
				server.logWorkerExit(process, request)
			}
		}
	}()
	if !stopCancellation() || ctx.Err() != nil {
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	server.lock.Lock()
	defer server.lock.Unlock()
	if server.closed || server.lifetimeContext.Err() != nil {
		return nil, status.Error(codes.Unavailable, "Persistent runner is shutting down")
	}
	if sessionContext.Err() != nil {
		return nil, status.Error(codes.Canceled, "Persistent worker session was closed while it was being created")
	}
	select {
	case <-process.Done():
		return nil, server.attachStderr(
			status.Errorf(codes.Unavailable, "Persistent worker exited during startup: %v", process.Wait()),
			request.GetProcessStderrPath(),
			0,
		)
	default:
	}
	session := &persistentRunnerSession{
		process:    process,
		stderrPath: request.GetProcessStderrPath(),
		logExit:    sync.OnceFunc(func() { server.logWorkerExit(process, request) }),
		done:       make(chan struct{}),
	}
	server.sessions[sessionID] = session
	retained = true
	response = &runner_pb.CreateSessionResponse{SessionId: sessionID}
	if server.sessionLeaseDuration > 0 {
		session.leaseExpiration = time.Now().Add(server.sessionLeaseDuration)
		session.leaseTimer = time.AfterFunc(server.sessionLeaseDuration, func() {
			server.closeSessionIfExpired(sessionID, session)
		})
		response.LeaseDuration = durationpb.New(server.sessionLeaseDuration)
	}
	server.operations.Add(1)
	go func() {
		defer server.operations.Done()
		<-process.Done()
		cancelSession()
		server.lock.Lock()
		expectedExit := session.closing || server.closed
		server.lock.Unlock()
		if !expectedExit {
			session.logExit()
		}
		session.err = server.releaseCleaner()
		server.lock.Lock()
		delete(server.sessions, sessionID)
		if session.leaseTimer != nil {
			session.leaseTimer.Stop()
		}
		server.closeError = errors.Join(server.closeError, session.err)
		server.lock.Unlock()
		close(session.done)
	}()
	return response, nil
}

// closeSessionIfExpired is called when a session's lease may have
// expired. The timer isn't updated when leases are extended, meaning that
// it needs to be rescheduled if the session has been used or renewed.
func (server *PersistentRunner) closeSessionIfExpired(sessionID string, session *persistentRunnerSession) {
	server.lock.Lock()
	if server.closed || session.closing || server.sessions[sessionID] != session {
		server.lock.Unlock()
		return
	}
	remaining := time.Until(session.leaseExpiration)
	if session.busy {
		remaining = server.sessionLeaseDuration
	}
	if remaining > 0 {
		session.leaseTimer.Reset(remaining)
		server.lock.Unlock()
		return
	}
	session.closing = true
	server.lock.Unlock()

	log.Printf("Closing persistent worker session %s, as its lease has expired", sessionID)
	if err := session.process.Close(); err != nil {
		log.Printf("Failed to close persistent worker session %s: %s", sessionID, err)
	}
}

// renewLease extends the lease of a session. The runner's lock must be
// held by the caller.
func (server *PersistentRunner) renewLease(session *persistentRunnerSession) {
	if server.sessionLeaseDuration > 0 {
		session.leaseExpiration = time.Now().Add(server.sessionLeaseDuration)
	}
}

// RenewSession extends the lease of a session, so that its compiler
// remains available while no requests are sent to it.
func (server *PersistentRunner) RenewSession(ctx context.Context, request *runner_pb.SessionRequest) (*emptypb.Empty, error) {
	if request.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Missing session ID")
	}
	server.lock.Lock()
	defer server.lock.Unlock()
	if server.closed {
		return nil, status.Error(codes.Unavailable, "Persistent runner is shutting down")
	}
	session := server.sessions[request.SessionId]
	if session == nil || session.closing {
		return nil, status.Error(codes.NotFound, "Persistent worker session does not exist")
	}
	server.renewLease(session)
	return &emptypb.Empty{}, nil
}

func confirmedSessionCreationFailure(err error) error {
	creationStatus, detailError := status.Convert(err).WithDetails(&runner_pb.CreateSessionFailure{})
	if detailError != nil {
		return err
	}
	return creationStatus.Err()
}

func (server *PersistentRunner) logWorkerExit(process *PersistentWorkerProcess, request *runner_pb.CreateSessionRequest) {
	exitStatus := "exit status 0"
	if err := process.Wait(); err != nil {
		exitStatus = err.Error()
	}
	tail, err := server.readStderrTail(request.GetProcessStderrPath(), 0)
	log.Printf("Persistent worker exited: executable=%q input_root=%q exit_status=%q stderr_tail=%q stderr_read_error=%v", request.Arguments[0], request.InputRootDirectory, exitStatus, tail, err)
}

// attachStderr extends an error with the output that the worker wrote to
// standard error after the provided offset. This is often the only
// explanation for why a worker exited.
func (server *PersistentRunner) attachStderr(err error, logPath string, minimumOffset int64) error {
	tail, readError := server.readStderrTail(logPath, minimumOffset)
	if readError != nil || len(tail) == 0 {
		return err
	}
	statusProto := status.Convert(err).Proto()
	// Protobuf strings must be valid UTF-8, while the output may not be.
	// Truncating it may also have split up a character.
	statusProto.Message += "\nStandard error of persistent worker:\n" + strings.ToValidUTF8(string(tail), "\uFFFD")
	return status.ErrorProto(statusProto)
}

func (server *PersistentRunner) openStderr(logPath string) (filesystem.FileReader, error) {
	resolver := buildDirectoryPathResolver{
		stack: util.NewNonEmptyStack(filesystem.NopDirectoryCloser(server.localRunner.buildDirectory)),
	}
	defer resolver.closeAll()
	if err := path.Resolve(path.UNIXFormat.NewParser(logPath), path.NewRelativeScopeWalker(&resolver)); err != nil {
		return nil, err
	}
	if resolver.TerminalName == nil {
		return nil, status.Error(codes.InvalidArgument, "Path resolves to a directory")
	}
	return resolver.stack.Peek().OpenRead(*resolver.TerminalName)
}

// getStderrSize returns how much a worker has written to standard error, so
// that output of subsequent requests can be told apart. If the size can't be
// determined, all output is assumed to belong to the next request.
func (server *PersistentRunner) getStderrSize(logPath string) int64 {
	file, err := server.openStderr(logPath)
	if err != nil {
		return 0
	}
	defer file.Close()
	size, err := file.Len()
	if err != nil {
		return 0
	}
	return size
}

// readStderrTail returns the last part of what a worker wrote to standard
// error, excluding anything before the provided offset.
func (server *PersistentRunner) readStderrTail(logPath string, minimumOffset int64) ([]byte, error) {
	file, err := server.openStderr(logPath)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	size, err := file.Len()
	if err != nil {
		return nil, err
	}
	const maximumStderrTailSizeBytes = 8 * 1024
	tail := make([]byte, max(0, min(size-minimumOffset, maximumStderrTailSizeBytes)))
	count, err := file.ReadAt(tail, size-int64(len(tail)))
	if err == io.EOF {
		err = nil
	}
	return tail[:count], err
}

// ExecuteInPersistentWorker exchanges opaque request and response
// payloads with a session's compiler. Concurrent requests to the same
// session are rejected rather than queued. Cancelling an in-flight
// exchange or encountering a framing or I/O error terminates the compiler.
//
// NOT_FOUND is returned only if nothing was sent to the compiler, because
// the session does not exist or its process has already exited.
func (server *PersistentRunner) ExecuteInPersistentWorker(ctx context.Context, request *runner_pb.ExecuteInPersistentWorkerRequest) (*runner_pb.ExecuteInPersistentWorkerResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if request.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Missing session ID")
	}
	server.lock.Lock()
	if server.closed {
		server.lock.Unlock()
		return nil, status.Error(codes.Unavailable, "Persistent runner is shutting down")
	}
	session := server.sessions[request.SessionId]
	if session == nil || session.closing {
		server.lock.Unlock()
		return nil, status.Error(codes.NotFound, "Persistent worker session does not exist")
	}
	if session.busy {
		server.lock.Unlock()
		return nil, status.Error(codes.FailedPrecondition, "Persistent worker session is already executing")
	}
	select {
	case <-session.process.Done():
		// The process exited, but the session hasn't been removed yet.
		server.lock.Unlock()
		return nil, status.Error(codes.NotFound, "Persistent worker process has already exited")
	default:
	}
	session.busy = true
	server.lock.Unlock()
	defer func() {
		server.lock.Lock()
		session.busy = false
		server.renewLease(session)
		server.lock.Unlock()
	}()

	stderrOffset := server.getStderrSize(session.stderrPath)
	getResourceUsage := measurePersistentWorkerResourceUsage(session.process.command.Process.Pid)
	response, err := session.process.Execute(ctx, request.SerializedWorkRequest)
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		select {
		case <-session.process.Done():
			session.logExit()
		default:
		}
		if errors.Is(err, ErrWorkerExitedBeforeRequest) {
			// The worker exited right before sending the request, and
			// hadn't been reaped when checking for this above.
			return nil, status.Error(codes.NotFound, "Persistent worker process has already exited")
		}
		return nil, server.attachStderr(
			util.StatusWrapWithCode(err, codes.Unavailable, "Persistent worker exchange failed"),
			session.stderrPath,
			stderrOffset,
		)
	}
	resourceUsage, memorySizeBytes := getResourceUsage()
	executeResponse := &runner_pb.ExecuteInPersistentWorkerResponse{
		SerializedWorkResponse:       response,
		UnreclaimableMemorySizeBytes: uint64(memorySizeBytes),
	}
	if resourceUsage != nil {
		// Failing to report resource usage must not discard the
		// results of a request that completed successfully.
		if message, err := anypb.New(resourceUsage); err == nil {
			executeResponse.ResourceUsage = append(executeResponse.ResourceUsage, message)
		}
	}
	return executeResponse, nil
}

// CloseSession terminates and reaps a session's compiler, interrupting
// any active exchange. If the session is still being created, creation is
// cancelled. Repeated closes and unknown, nonempty session IDs succeed.
// Unknown IDs are remembered for a while, so that a request to create the
// session that is delivered late does not start a compiler.
func (server *PersistentRunner) CloseSession(ctx context.Context, request *runner_pb.SessionRequest) (*emptypb.Empty, error) {
	if request.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "Missing session ID")
	}
	server.lock.Lock()
	if creation := server.creations[request.SessionId]; creation != nil {
		server.lock.Unlock()
		creation.cancel()
		select {
		case <-creation.done:
			if creation.err != nil {
				return nil, util.StatusWrapWithCode(creation.err, codes.Internal, "Failed to stop persistent worker during creation")
			}
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		server.lock.Lock()
	}
	session := server.sessions[request.SessionId]
	if session != nil {
		session.closing = true
	} else if _, ok := server.closedSessionIDs[request.SessionId]; !ok {
		server.closedSessionIDs[request.SessionId] = struct{}{}
		time.AfterFunc(closedSessionIDRetention, func() {
			server.lock.Lock()
			delete(server.closedSessionIDs, request.SessionId)
			server.lock.Unlock()
		})
	}
	server.lock.Unlock()
	if session != nil {
		if err := session.process.Close(); err != nil {
			return nil, util.StatusWrapWithCode(err, codes.Internal, "Failed to close persistent worker")
		}
		select {
		case <-session.done:
			if session.err != nil {
				return nil, session.err
			}
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	return &emptypb.Empty{}, nil
}

// Close stops session creation, cancels startup, and terminates retained
// compilers. It waits for process cleanup and may be called multiple
// times, including concurrently.
func (server *PersistentRunner) Close() error {
	server.closeOnce.Do(func() {
		server.lock.Lock()
		server.closed = true
		server.cancel()
		sessions := make([]*persistentRunnerSession, 0, len(server.sessions))
		for _, session := range server.sessions {
			sessions = append(sessions, session)
		}
		server.lock.Unlock()
		var closeError error
		for _, session := range sessions {
			closeError = errors.Join(closeError, session.process.Close())
		}
		server.operations.Wait()
		server.lock.Lock()
		server.closeError = errors.Join(server.closeError, closeError)
		server.lock.Unlock()
	})
	return server.closeError
}

func (server *PersistentRunner) releaseCleaner() error {
	if server.idleInvoker == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return server.idleInvoker.Release(ctx)
}
