package builder

import (
	"context"
	"crypto/sha256"
	"errors"
	"log"
	"slices"
	"sync"
	"time"

	re_cas "github.com/buildbarn/bb-remote-execution/pkg/cas"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	runner_pb "github.com/buildbarn/bb-remote-execution/pkg/proto/runner"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PersistentWorkerSessionResources contains the resources that are needed
// to run a single persistent worker session. As a session may be used by
// any execution slot, these must not be shared with a slot.
type PersistentWorkerSessionResources struct {
	// BuildDirectoryCreator must provide isolated session directories.
	// Outputs that are uploaded from these directories must be written to
	// BlobUploader.
	BuildDirectoryCreator BuildDirectoryCreator
	// ReadInfo is used to read files containing arguments while an action
	// is running. Any time spent doing so should suspend Clock.
	ReadInfo cas.ReadInfo
	// BlobUploader receives the outputs of actions. Flush is called before
	// an action completes, so that writes may be batched.
	BlobUploader re_cas.BlobUploader
	Flush        StorageFlusher
	// FilePool must outlive individual actions.
	FilePool pool.FilePool
	// GetFilePoolUtilization optionally returns the fraction of FilePool's
	// quota that is in use.
	GetFilePoolUtilization func() float64
	// Clock is used to enforce execution timeouts.
	Clock clock.Clock
}

// persistentWorkerSession is a place in the pool that can hold one
// persistent worker process and its workspace. At any point in time it is
// either idle or owned by a single PersistentBuildExecutor.
type persistentWorkerSession struct {
	PersistentWorkerSessionResources
	pool *PersistentWorkerSessionPool

	// If nil, no process is running.
	workspace        *PersistentWorkerWorkspace
	compatibilityKey [sha256.Size]byte
	// Set before asking the runner to start a process. If it's unknown
	// whether that succeeded, this can be used to stop it.
	sessionID string
	// Number of requests sent to the process.
	requestsCount uint64
	retiring      bool

	// Amount of memory used by the process when it last completed a
	// request. Protected by the pool's lock.
	memorySizeBytes uint64
}

// maximumIdleFilePoolUtilization is the maximum fraction of the file pool's
// quota that may be in use while a process is idle. At that point, only files
// remain that the process has created for its own use. If these were
// permitted to accumulate, they would eventually cause an action to fail.
const maximumIdleFilePoolUtilization = 0.5

type persistentWorkerSessionLease struct {
	duration time.Duration
	renewAt  time.Time
}

// PersistentWorkerSessionPool holds the persistent worker processes of a
// single runner. It allows any execution slot to reuse any idle process
// that is compatible with its action. Once the maximum number of processes
// is reached, the least recently used idle process is stopped to make room.
type PersistentWorkerSessionPool struct {
	lifetimeContext       context.Context
	runner                runner_pb.PersistentRunnerClient
	clock                 clock.Clock
	sessionCleanupTimeout time.Duration
	// If zero, no limit is enforced.
	maximumMemorySizeBytes uint64

	closeLock sync.Mutex

	lock   sync.Mutex
	closed bool
	// Number of PersistentBuildExecutors that may acquire sessions.
	users int
	// Idle sessions, ordered from least to most recently used.
	idle []*persistentWorkerSession
	// Leases of all processes that are running, including the ones that
	// are executing an action, as downloading inputs and uploading outputs
	// may take longer than the duration of the lease.
	leases map[string]persistentWorkerSessionLease
	// Sum of the memory used by all processes.
	memorySizeBytes uint64
}

// NewPersistentWorkerSessionPool creates a pool that retains at most one
// persistent worker process for every element of resources. There must be
// at least as many elements as PersistentBuildExecutors using the pool. The
// context must outlive individual actions. SessionCleanupTimeout bounds
// cleanup independently of action cancellation. If maximumMemorySizeBytes is
// non-zero, idle processes are stopped if processes collectively use more
// memory than that.
func NewPersistentWorkerSessionPool(ctx context.Context, runner runner_pb.PersistentRunnerClient, clock clock.Clock, sessionCleanupTimeout time.Duration, maximumMemorySizeBytes uint64, resources []PersistentWorkerSessionResources) *PersistentWorkerSessionPool {
	registerPersistentWorkerPrometheusMetrics()

	sessionPool := &PersistentWorkerSessionPool{
		lifetimeContext:        ctx,
		runner:                 runner,
		clock:                  clock,
		sessionCleanupTimeout:  sessionCleanupTimeout,
		maximumMemorySizeBytes: maximumMemorySizeBytes,
		leases:                 map[string]persistentWorkerSessionLease{},
	}
	for _, sessionResources := range resources {
		sessionPool.idle = append(sessionPool.idle, &persistentWorkerSession{
			PersistentWorkerSessionResources: sessionResources,
			pool:                             sessionPool,
		})
	}
	return sessionPool
}

func (sessionPool *PersistentWorkerSessionPool) addUser() {
	sessionPool.lock.Lock()
	sessionPool.users++
	sessionPool.lock.Unlock()
}

func (sessionPool *PersistentWorkerSessionPool) removeUser() {
	sessionPool.lock.Lock()
	sessionPool.users--
	sessionPool.lock.Unlock()
}

// takeIdle removes the preferred idle session for a compatibility key
// from the pool. These are, in order, the most recently used compatible
// process, a place without a process, the least recently used process, and
// a process that previously could not be stopped.
func (sessionPool *PersistentWorkerSessionPool) takeIdle(compatibilityKey [sha256.Size]byte) (*persistentWorkerSession, error) {
	sessionPool.lock.Lock()
	defer sessionPool.lock.Unlock()
	if sessionPool.closed || sessionPool.lifetimeContext.Err() != nil {
		return nil, status.Error(codes.Unavailable, "Persistent worker session pool is shutting down")
	}
	selected := -1
	selectedRank := 0
	for index, session := range sessionPool.idle {
		rank := 1
		switch {
		case session.workspace == nil:
			rank = 3
		case session.isUnusable():
		case session.compatibilityKey == compatibilityKey:
			rank = 4
		default:
			rank = 2
		}
		if rank > selectedRank || (rank == 4 && selectedRank == 4) {
			selected, selectedRank = index, rank
		}
	}
	if selected < 0 {
		return nil, status.Error(codes.FailedPrecondition, "No persistent worker session is available")
	}
	return sessionPool.takeIdleAtIndex(selected), nil
}

// takeIdleAtIndex removes a session from the list of idle sessions. The
// pool's lock must be held by the caller.
func (sessionPool *PersistentWorkerSessionPool) takeIdleAtIndex(index int) *persistentWorkerSession {
	session := sessionPool.idle[index]
	sessionPool.idle = slices.Delete(sessionPool.idle, index, index+1)
	if session.sessionID != "" {
		persistentWorkerProcessesIdle.Dec()
		persistentWorkerProcessesBusy.Inc()
	}
	return session
}

// acquire exclusive ownership of a session. Its workspace is either
// compatible with the provided key, or nil. The session must be returned by
// calling release().
func (sessionPool *PersistentWorkerSessionPool) acquire(ctx context.Context, compatibilityKey [sha256.Size]byte) (*persistentWorkerSession, error) {
	session, err := sessionPool.takeIdle(compatibilityKey)
	if err != nil {
		return nil, err
	}
	if session.workspace != nil {
		reason := persistentWorkerStopReasonEvicted
		if session.isUnusable() {
			reason = persistentWorkerStopReasonFailed
		} else if session.compatibilityKey == compatibilityKey {
			return session, nil
		}
		if err := session.retireWithTimeout(ctx, reason); err != nil {
			sessionPool.release(session)
			return nil, err
		}
	}
	return session, nil
}

func (sessionPool *PersistentWorkerSessionPool) release(session *persistentWorkerSession) {
	sessionPool.lock.Lock()
	sessionPool.idle = append(sessionPool.idle, session)
	if session.sessionID != "" {
		persistentWorkerProcessesBusy.Dec()
		persistentWorkerProcessesIdle.Inc()
	}
	sessionPool.lock.Unlock()
}

// takeExcess removes the least recently used idle process from the pool if
// processes collectively use too much memory, skipping ones that have already
// been attempted. It also returns the amount of memory that the process uses.
// This no longer counts toward the total, so that other callers don't stop
// more processes than needed while this one is being stopped.
func (sessionPool *PersistentWorkerSessionPool) takeExcess(attempted map[*persistentWorkerSession]struct{}) (*persistentWorkerSession, uint64) {
	sessionPool.lock.Lock()
	defer sessionPool.lock.Unlock()
	if sessionPool.maximumMemorySizeBytes == 0 || sessionPool.memorySizeBytes <= sessionPool.maximumMemorySizeBytes {
		return nil, 0
	}
	for index, session := range sessionPool.idle {
		if _, ok := attempted[session]; !ok && session.memorySizeBytes > 0 {
			memorySizeBytes := session.memorySizeBytes
			session.setMemorySizeLocked(0)
			return sessionPool.takeIdleAtIndex(index), memorySizeBytes
		}
	}
	return nil, 0
}

// enforceMemoryLimit stops idle processes until the remaining ones don't
// exceed the maximum amount of memory, or until none are idle. It must only
// be called by a PersistentBuildExecutor that does not own a session, as it
// only takes a single one at a time. This ensures that there are enough
// sessions for all others.
func (sessionPool *PersistentWorkerSessionPool) enforceMemoryLimit(ctx context.Context) {
	attempted := map[*persistentWorkerSession]struct{}{}
	for {
		session, memorySizeBytes := sessionPool.takeExcess(attempted)
		if session == nil {
			return
		}
		attempted[session] = struct{}{}
		if err := session.retireWithTimeout(ctx, persistentWorkerStopReasonMemoryLimit); err != nil {
			log.Printf("Failed to stop persistent worker to free up memory: %s", err)
			session.setMemorySize(memorySizeBytes)
		}
		sessionPool.release(session)
	}
}

// takeUnusable removes an idle session from the pool whose process can no
// longer be used, skipping ones that have already been attempted.
func (sessionPool *PersistentWorkerSessionPool) takeUnusable(attempted map[*persistentWorkerSession]struct{}) *persistentWorkerSession {
	sessionPool.lock.Lock()
	defer sessionPool.lock.Unlock()
	for index, session := range sessionPool.idle {
		if _, ok := attempted[session]; !ok && session.workspace != nil && session.isUnusable() {
			return sessionPool.takeIdleAtIndex(index)
		}
	}
	return nil
}

// checkReadiness stops idle processes that can no longer be used. It fails
// if this leaves no session that can be used to execute an action.
func (sessionPool *PersistentWorkerSessionPool) checkReadiness(ctx context.Context) error {
	// Only take a single session at a time. The caller isn't executing an
	// action, so this leaves enough sessions for all other slots.
	var retireErrors []error
	attempted := map[*persistentWorkerSession]struct{}{}
	for {
		session := sessionPool.takeUnusable(attempted)
		if session == nil {
			break
		}
		attempted[session] = struct{}{}
		if err := session.retireWithTimeout(ctx, persistentWorkerStopReasonFailed); err != nil {
			retireErrors = append(retireErrors, err)
		}
		sessionPool.release(session)
	}
	if len(retireErrors) == 0 {
		return nil
	}

	sessionPool.lock.Lock()
	defer sessionPool.lock.Unlock()
	for _, session := range sessionPool.idle {
		if session.workspace == nil || !session.isUnusable() {
			return nil
		}
	}
	return errors.Join(retireErrors...)
}

// close stops all processes, unless there are PersistentBuildExecutors
// that can still use them. It may be called again if it fails.
func (sessionPool *PersistentWorkerSessionPool) close(ctx context.Context) error {
	sessionPool.closeLock.Lock()
	defer sessionPool.closeLock.Unlock()

	sessionPool.lock.Lock()
	if sessionPool.users > 0 {
		sessionPool.lock.Unlock()
		return nil
	}
	sessionPool.closed = true
	var sessions []*persistentWorkerSession
	for len(sessionPool.idle) > 0 {
		sessions = append(sessions, sessionPool.takeIdleAtIndex(0))
	}
	sessionPool.lock.Unlock()

	// Stop all processes in parallel, so that the time needed to shut
	// down does not depend on the size of the pool.
	closeErrors := make([]error, len(sessions))
	var wait sync.WaitGroup
	for index, session := range sessions {
		wait.Add(1)
		go func() {
			defer wait.Done()
			closeErrors[index] = session.retireWithTimeout(ctx, persistentWorkerStopReasonShutdown)
			sessionPool.release(session)
		}()
	}
	wait.Wait()
	return errors.Join(closeErrors...)
}

// RenewLeases renews the leases of all processes that have not been renewed
// recently. Processes that have disappeared are ignored. These are replaced
// when they are used by an action.
func (sessionPool *PersistentWorkerSessionPool) RenewLeases(ctx context.Context) error {
	now := sessionPool.clock.Now()
	var sessionIDs []string
	sessionPool.lock.Lock()
	for sessionID, lease := range sessionPool.leases {
		if !now.Before(lease.renewAt) {
			sessionIDs = append(sessionIDs, sessionID)
		}
	}
	sessionPool.lock.Unlock()

	slices.Sort(sessionIDs)
	for _, sessionID := range sessionIDs {
		_, err := sessionPool.runner.RenewSession(ctx, &runner_pb.SessionRequest{SessionId: sessionID})
		if err != nil && status.Code(err) != codes.NotFound {
			return util.StatusWrapf(err, "Failed to renew persistent worker session %#v", sessionID)
		}
		sessionPool.lock.Lock()
		if lease, ok := sessionPool.leases[sessionID]; ok {
			if err == nil {
				lease.renewAt = now.Add(lease.duration / 3)
				sessionPool.leases[sessionID] = lease
			} else {
				delete(sessionPool.leases, sessionID)
			}
		}
		sessionPool.lock.Unlock()
	}
	return nil
}

// KeepLeasesAlive periodically calls RenewLeases until the context is
// cancelled. It must run for as long as processes need to be retained.
func (sessionPool *PersistentWorkerSessionPool) KeepLeasesAlive(ctx context.Context) {
	for {
		timer, timerChannel := sessionPool.clock.NewTimer(time.Second)
		select {
		case <-timerChannel:
		case <-ctx.Done():
			timer.Stop()
			return
		}
		renewContext, cancel := context.WithTimeout(ctx, sessionPool.sessionCleanupTimeout)
		if err := sessionPool.RenewLeases(renewContext); err != nil && ctx.Err() == nil {
			log.Print(err)
		}
		cancel()
	}
}

func (sessionPool *PersistentWorkerSessionPool) addLease(sessionID string, duration time.Duration) {
	if duration > 0 {
		sessionPool.lock.Lock()
		sessionPool.leases[sessionID] = persistentWorkerSessionLease{
			duration: duration,
			renewAt:  sessionPool.clock.Now().Add(duration / 3),
		}
		sessionPool.lock.Unlock()
	}
}

func (sessionPool *PersistentWorkerSessionPool) removeLease(sessionID string) {
	sessionPool.lock.Lock()
	delete(sessionPool.leases, sessionID)
	sessionPool.lock.Unlock()
}

// isUnusable returns whether a session that has a workspace needs to be
// retired before the session can be used again.
func (session *persistentWorkerSession) isUnusable() bool {
	return session.retiring || session.workspace.context.Err() != nil
}

// setProcess is called right before requesting that the runner starts a
// process having the provided session ID.
func (session *persistentWorkerSession) setProcess(sessionID string) {
	session.sessionID = sessionID
	session.requestsCount = 0
	persistentWorkerProcessesBusy.Inc()
}

// forgetProcess is called when the runner reported that the session's
// process does not exist. This permits a new one to be created.
func (session *persistentWorkerSession) forgetProcess() {
	session.pool.removeLease(session.sessionID)
	session.setMemorySize(0)
	session.sessionID = ""
	persistentWorkerProcessesBusy.Dec()
}

// setMemorySize records how much memory the session's process is using.
func (session *persistentWorkerSession) setMemorySize(sizeBytes uint64) {
	session.pool.lock.Lock()
	session.setMemorySizeLocked(sizeBytes)
	session.pool.lock.Unlock()
}

// setMemorySizeLocked is identical to setMemorySize, except that the pool's
// lock must be held by the caller.
func (session *persistentWorkerSession) setMemorySizeLocked(sizeBytes uint64) {
	persistentWorkerMemorySizeBytes.Add(float64(sizeBytes) - float64(session.memorySizeBytes))
	session.pool.memorySizeBytes += sizeBytes - session.memorySizeBytes
	session.memorySizeBytes = sizeBytes
}

func (session *persistentWorkerSession) stopProcess(ctx context.Context, reason persistentWorkerStopReason) error {
	if session.sessionID != "" {
		if _, err := session.pool.runner.CloseSession(ctx, &runner_pb.SessionRequest{SessionId: session.sessionID}); err != nil {
			return util.StatusWrap(err, "Failed to stop persistent worker session")
		}
		session.forgetProcess()
		persistentWorkerProcessesStoppedTotal.WithLabelValues(string(reason)).Inc()
	}
	return nil
}

// retireWithTimeout stops the session's process and removes its workspace.
// The place in the pool can be reused afterwards.
func (session *persistentWorkerSession) retireWithTimeout(ctx context.Context, reason persistentWorkerStopReason) error {
	if session.workspace == nil {
		return nil
	}
	cleanupContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), session.pool.sessionCleanupTimeout)
	defer cancel()
	session.retiring = true
	if err := session.workspace.Close(cleanupContext, func(ctx context.Context) error {
		return session.stopProcess(ctx, reason)
	}); err != nil {
		return util.StatusWrap(err, "Failed to retire persistent worker workspace")
	}
	session.workspace = nil
	session.retiring = false
	return nil
}
