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
	workspace                *PersistentWorkerWorkspace
	compatibilityKey         [sha256.Size]byte
	sessionID                string
	sessionCreationUncertain bool
	retiring                 bool
}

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
}

// NewPersistentWorkerSessionPool creates a pool that retains at most one
// persistent worker process for every element of resources. There must be
// at least as many elements as PersistentBuildExecutors using the pool. The
// context must outlive individual actions. SessionCleanupTimeout bounds
// cleanup independently of action cancellation.
func NewPersistentWorkerSessionPool(ctx context.Context, runner runner_pb.PersistentRunnerClient, clock clock.Clock, sessionCleanupTimeout time.Duration, resources []PersistentWorkerSessionResources) *PersistentWorkerSessionPool {
	sessionPool := &PersistentWorkerSessionPool{
		lifetimeContext:       ctx,
		runner:                runner,
		clock:                 clock,
		sessionCleanupTimeout: sessionCleanupTimeout,
		leases:                map[string]persistentWorkerSessionLease{},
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
	session := sessionPool.idle[selected]
	sessionPool.idle = slices.Delete(sessionPool.idle, selected, selected+1)
	return session, nil
}

// acquire exclusive ownership of a session. Its workspace is either
// compatible with the provided key, or nil. The session must be returned by
// calling release().
func (sessionPool *PersistentWorkerSessionPool) acquire(ctx context.Context, compatibilityKey [sha256.Size]byte) (*persistentWorkerSession, error) {
	session, err := sessionPool.takeIdle(compatibilityKey)
	if err != nil {
		return nil, err
	}
	if session.workspace != nil && session.sessionCreationUncertain {
		// An ambiguous CreateSession failure left the creation
		// outcome unknown. The workspace is retained, as a live
		// worker process might still be using its files, so it must
		// not be retired: a non-forced stop would fail, and a failed
		// workspace.Close permanently forbids further Prepare calls
		// (matching the contract "a failed stop retains the workspace
		// and may be retried"). Instead the session is handed back to
		// createProcess, which reattempts CreateSession on the same
		// workspace. This is only valid for a compatible command, as
		// the workspace was set up for this compatibility key.
		if session.compatibilityKey == compatibilityKey {
			session.retiring = false
			return session, nil
		}
		// A mismatched command cannot reuse the workspace, and retiring
		// it is impossible without wedging it. Fail this acquire and
		// return the place, leaving the uncertain workspace intact for
		// the matching command to retry or for shutdown to resolve.
		sessionPool.release(session)
		return nil, status.Error(codes.FailedPrecondition, "Persistent worker session has an uncertain creation outcome for a different command")
	}
	if session.workspace != nil && (session.isUnusable() || session.compatibilityKey != compatibilityKey) {
		if err := session.retireWithTimeout(ctx, false); err != nil {
			sessionPool.release(session)
			return nil, err
		}
	}
	return session, nil
}

func (sessionPool *PersistentWorkerSessionPool) release(session *persistentWorkerSession) {
	sessionPool.lock.Lock()
	sessionPool.idle = append(sessionPool.idle, session)
	sessionPool.lock.Unlock()
}

// takeUnusable removes an idle session from the pool whose process can no
// longer be used, skipping ones that have already been attempted. Sessions
// whose creation outcome is unknown are skipped, as they are retried by
// createProcess rather than retired.
func (sessionPool *PersistentWorkerSessionPool) takeUnusable(attempted map[*persistentWorkerSession]struct{}) *persistentWorkerSession {
	sessionPool.lock.Lock()
	defer sessionPool.lock.Unlock()
	for index, session := range sessionPool.idle {
		if _, ok := attempted[session]; !ok && session.workspace != nil && session.isUnusable() && !session.sessionCreationUncertain {
			sessionPool.idle = slices.Delete(sessionPool.idle, index, index+1)
			return session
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
		if err := session.retireWithTimeout(ctx, false); err != nil {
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
	sessions := sessionPool.idle
	sessionPool.idle = nil
	sessionPool.lock.Unlock()

	// Stop all processes in parallel, so that the time needed to shut
	// down does not depend on the size of the pool. Sessions whose
	// creation outcome is unknown are force-resolved: the pool's lifetime
	// is ending, so no worker can outlive it, and leaving them would leak
	// their workspace's build directory forever.
	closeErrors := make([]error, len(sessions))
	var wait sync.WaitGroup
	for index, session := range sessions {
		wait.Add(1)
		go func() {
			defer wait.Done()
			closeErrors[index] = session.retireWithTimeout(ctx, true)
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

// forgetProcess is called when the runner reported that the session's
// process no longer exists. This permits a new one to be created.
func (session *persistentWorkerSession) forgetProcess() {
	session.pool.removeLease(session.sessionID)
	session.sessionID = ""
}

// stopProcess stops the session's process. An ambiguous CreateSession
// failure leaves sessionCreationUncertain set, meaning a live worker
// process might still be using the workspace's files. Retirement (which
// deletes those files) is therefore refused unless force is true, which
// is only permitted at pool shutdown where no worker can outlive the
// pool. A non-forced stop leaves the workspace intact so that
// createProcess can retry CreateSession on it.
func (session *persistentWorkerSession) stopProcess(ctx context.Context, force bool) error {
	if session.sessionCreationUncertain && !force {
		return status.Error(codes.FailedPrecondition, "Cannot retire a session whose creation outcome is unknown")
	}
	session.sessionCreationUncertain = false
	if session.sessionID != "" {
		if _, err := session.pool.runner.CloseSession(ctx, &runner_pb.SessionRequest{SessionId: session.sessionID}); err != nil {
			return util.StatusWrap(err, "Failed to stop persistent worker session")
		}
		session.forgetProcess()
	}
	return nil
}

// retireWithTimeout stops the session's process and removes its workspace.
// The place in the pool can be reused afterwards. force permits retiring a
// session whose creation outcome is unknown; it must only be used at pool
// shutdown, where deleting the workspace is safe because no worker can
// outlive the pool's lifetime context.
func (session *persistentWorkerSession) retireWithTimeout(ctx context.Context, force bool) error {
	if session.workspace == nil {
		return nil
	}
	cleanupContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), session.pool.sessionCleanupTimeout)
	defer cancel()
	session.retiring = true
	if err := session.workspace.Close(cleanupContext, func(ctx context.Context) error {
		return session.stopProcess(ctx, force)
	}); err != nil {
		return util.StatusWrap(err, "Failed to retire persistent worker workspace")
	}
	session.workspace = nil
	session.retiring = false
	return nil
}
