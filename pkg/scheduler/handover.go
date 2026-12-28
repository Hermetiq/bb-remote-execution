package scheduler

import (
	"bytes"
	"context"
	"log"
	"time"

	"github.com/buildbarn/bb-remote-execution/pkg/proto/coordinator"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/schedulerhandover"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/schedulerstate"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	snapshotChunkSizeBytes = 1024 * 1024

	// DefaultHandoverPeerTimeout bounds how long either side of a
	// takeover waits for the other. The leader's queue is frozen while
	// it waits, so a candidate that stops responding must not be able
	// to stall builds indefinitely.
	DefaultHandoverPeerTimeout = 30 * time.Second

	// handoverTransferLeadershipTimeout bounds the leader's
	// TransferLeadership CAS against the coordinator. It contributes to
	// the candidate's overall deadline, so both sides share this constant
	// instead of duplicating a magic number that can silently drift.
	handoverTransferLeadershipTimeout = 10 * time.Second

	// handoverResolveTimeout bounds how long the leader may take to
	// determine the outcome of a failed TransferLeadership CAS.
	handoverResolveTimeout = 5 * time.Second

	// handoverResolveInterval is the delay between the candidate's reads
	// of the Lease while the leader's CAS may still be in progress.
	handoverResolveInterval = 500 * time.Millisecond

	// handoverRequestInterval limits how often a shutting down leader
	// asks the coordinator for a successor.
	handoverRequestInterval = time.Second
)

// handoverCandidateTimeout returns the deadline the candidate grants for the
// entire takeover, sized to the leader's worst case: a full peerTimeout for
// the frozen phase (quiesce + snapshot send + restore), the
// TransferLeadership CAS window, and a fresh peerTimeout for the activation
// phase (leadership transfer + commit acknowledgement).
//
// The leader applies these as three separate budgets, while the candidate's
// clock starts strictly before the leader's (dial + Begin). Granting the
// candidate a single peerTimeout therefore lets it expire while the leader
// still considers the handover healthy, retiring the old leader onto a dead
// candidate. Mirroring the leader's total keeps the two sides on the same
// side of the commit timeline.
func handoverCandidateTimeout(peerTimeout time.Duration) time.Duration {
	return 2*peerTimeout + handoverTransferLeadershipTimeout
}

// HandoverServer implements schedulerhandover.HandoverServer for the
// active leader scheduler instance.
type HandoverServer struct {
	schedulerhandover.UnimplementedHandoverServer
	gate              *LeaderGate
	coordinatorClient coordinator.CoordinatorClient
	peerTimeout       time.Duration
}

// NewHandoverServer creates a new HandoverServer backed by gate.
//
// coordinatorClient is used to transfer the Lease to the candidate. It
// may only be nil if no coordinator manages leadership. peerTimeout
// bounds both phases in which the leader waits for the candidate: from
// freezing the queue until the candidate has restored the snapshot,
// and from transferring leadership until the candidate has activated
// its queue.
func NewHandoverServer(gate *LeaderGate, coordinatorClient coordinator.CoordinatorClient, peerTimeout time.Duration) *HandoverServer {
	if peerTimeout <= 0 {
		peerTimeout = DefaultHandoverPeerTimeout
	}
	return &HandoverServer{
		gate:              gate,
		coordinatorClient: coordinatorClient,
		peerTimeout:       peerTimeout,
	}
}

// countSnapshotContents returns the number of tasks and operations
// contained in a snapshot. The leader announces these counts, so that
// the candidate can detect a snapshot that was not received in full.
func countSnapshotContents(snap *schedulerstate.Snapshot) (tasksCount, operationsCount uint32) {
	for _, pq := range snap.GetPlatformQueues() {
		for _, scq := range pq.GetSizeClassQueues() {
			tasksCount += uint32(len(scq.GetTasks()))
			for _, t := range scq.GetTasks() {
				operationsCount += uint32(len(t.GetOperations()))
			}
		}
	}
	return tasksCount, operationsCount
}

// runWithDeadline runs fn, which performs I/O on a handover stream, and
// stops waiting for it once deadline passes or ctx is canceled. Upon
// failure the caller must return from the RPC handler, as that cancels
// the stream and causes any Send() or Recv() that fn is blocked on to
// return.
func runWithDeadline(ctx context.Context, deadline time.Time, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return util.StatusFromContext(ctx)
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return status.Error(codes.DeadlineExceeded, "Handover candidate did not respond in time")
	}
	done := make(chan error, 1)
	go func() { done <- fn() }()
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return util.StatusFromContext(ctx)
	case <-timer.C:
		return status.Error(codes.DeadlineExceeded, "Handover candidate did not respond in time")
	}
}

// Ping verifies that the underlying InMemoryBuildQueue lock can be
// acquired and released promptly.
func (s *HandoverServer) Ping(ctx context.Context, req *schedulerhandover.PingRequest) (*schedulerhandover.PingResponse, error) {
	s.gate.Ping()
	return &schedulerhandover.PingResponse{}, nil
}

// TakeOver freezes the active leader's build queue, streams a snapshot
// to the candidate, transfers leadership after restoration is acknowledged,
// and transitions the old leader to GateRoleRetired.
func (s *HandoverServer) TakeOver(stream schedulerhandover.Handover_TakeOverServer) error {
	beginMsg, err := stream.Recv()
	if err != nil {
		return util.StatusWrap(err, "Failed to receive BeginRequest")
	}
	candidate := beginMsg.GetBegin().GetCandidate()
	if candidate.GetLeaderId() == "" || candidate.GetClientEndpoint() == "" || candidate.GetWorkerEndpoint() == "" || candidate.GetStateEndpoint() == "" || candidate.GetHandoverEndpoint() == "" {
		return status.Error(codes.InvalidArgument, "Candidate endpoints must be provided in BeginRequest")
	}

	// The queue is frozen from here on. Bound the time spent waiting
	// for the candidate, so that a candidate that disappears without
	// closing its connection cannot stall all builds.
	frozenDeadline := time.Now().Add(s.peerTimeout)
	quiesceCtx, cancelQuiesce := context.WithDeadline(stream.Context(), frozenDeadline)
	err = s.gate.BeginHandoverContext(quiesceCtx)
	cancelQuiesce()
	if err != nil {
		return err
	}
	mayAbort, transferred := true, false
	defer func() {
		if transferred {
			s.gate.CommitHandover(candidate)
		} else if mayAbort {
			s.gate.AbortHandover()
		}
	}()

	// Take and marshal the snapshot synchronously while the queue is
	// frozen, so AbortHandover can never race with Snapshot() if the
	// peer timeout expires during stream I/O.
	snap, err := s.gate.BuildQueue().Snapshot()
	if err != nil {
		return util.StatusWrap(err, "Failed to snapshot build queue state")
	}
	snapBytes, err := proto.Marshal(snap)
	if err != nil {
		return util.StatusWrap(err, "Failed to marshal build queue snapshot")
	}
	tasksCount, operationsCount := countSnapshotContents(snap)

	if err := runWithDeadline(stream.Context(), frozenDeadline, func() error {
		return sendSnapshotAndAwaitRestore(stream, snapBytes, tasksCount, operationsCount)
	}); err != nil {
		return err
	}

	// Only the old leader may change the Lease. Once a write has been
	// attempted, transport failure is not evidence that it did not commit.
	mayAbort = false
	epoch := beginMsg.GetBegin().GetExpectedEpoch() + 1
	if s.coordinatorClient != nil {
		transferCtx, cancel := context.WithTimeout(context.WithoutCancel(stream.Context()), handoverTransferLeadershipTimeout)
		result, transferErr := s.coordinatorClient.TransferLeadership(transferCtx, &coordinator.TransferLeadershipRequest{
			Target: candidate, ExpectedEpoch: beginMsg.GetBegin().GetExpectedEpoch(),
		})
		cancel()
		if transferErr != nil {
			resolveCtx, resolveCancel := context.WithTimeout(context.WithoutCancel(stream.Context()), handoverResolveTimeout)
			current, resolveErr := s.coordinatorClient.GetLeadership(resolveCtx, &coordinator.GetLeadershipRequest{FencePendingTransfer: true})
			resolveCancel()
			if resolveErr == nil && current.GetLeader().GetLeaderId() == candidate.GetLeaderId() && current.GetLeaseEpoch() > beginMsg.GetBegin().GetExpectedEpoch() {
				epoch = current.GetLeaseEpoch()
			} else if resolveErr == nil && current.GetRole() == coordinator.Role_LEADER && current.GetLeaseEpoch() == beginMsg.GetBegin().GetExpectedEpoch() {
				mayAbort = true
				return util.StatusWrap(transferErr, "Leadership transfer did not commit")
			} else {
				err := util.StatusWrap(transferErr, "Cannot safely resolve leadership transfer; fencing scheduler")
				s.gate.Fence(err)
				return err
			}
		} else {
			epoch = result.GetNewEpoch()
		}
	}
	transferred = true
	// Keep callers parked until the candidate has enabled its restored
	// queue, but not indefinitely. A lost or late acknowledgement still
	// retires O: the Lease already belongs to N.
	return runWithDeadline(stream.Context(), time.Now().Add(s.peerTimeout), func() error {
		if err := stream.Send(&schedulerhandover.HandoverLeaderToClient{
			Message: &schedulerhandover.HandoverLeaderToClient_LeadershipTransferred_{
				LeadershipTransferred: &schedulerhandover.HandoverLeaderToClient_LeadershipTransferred{Epoch: epoch},
			},
		}); err != nil {
			return util.StatusWrap(err, "Failed to send leadership transfer result")
		}
		ackMsg, err := stream.Recv()
		if err != nil {
			return util.StatusWrap(err, "Failed to receive activation acknowledgement")
		}
		if !ackMsg.GetCommit().GetCommitted() {
			return status.Error(codes.Aborted, "Candidate did not acknowledge activation")
		}
		return nil
	})
}

// sendSnapshotAndAwaitRestore streams a marshaled snapshot of the frozen
// build queue to the candidate, and waits for the candidate to report
// that it restored the snapshot successfully.
func sendSnapshotAndAwaitRestore(stream schedulerhandover.Handover_TakeOverServer, snapBytes []byte, tasksCount, operationsCount uint32) error {
	// Always send at least one chunk, so that an empty snapshot is
	// still terminated by a chunk with IsLast set.
	for offset := 0; ; offset += snapshotChunkSizeBytes {
		end := min(offset+snapshotChunkSizeBytes, len(snapBytes))
		isLast := end == len(snapBytes)
		if err := stream.Send(&schedulerhandover.HandoverLeaderToClient{
			Message: &schedulerhandover.HandoverLeaderToClient_SnapshotChunk_{
				SnapshotChunk: &schedulerhandover.HandoverLeaderToClient_SnapshotChunk{
					Data:            snapBytes[offset:end],
					IsLast:          isLast,
					TasksCount:      tasksCount,
					OperationsCount: operationsCount,
				},
			},
		}); err != nil {
			return util.StatusWrap(err, "Failed to send snapshot chunk")
		}
		if isLast {
			break
		}
	}

	ackMsg, err := stream.Recv()
	if err != nil {
		return util.StatusWrap(err, "Failed to receive RestoredAck from candidate")
	}
	ack := ackMsg.GetRestoredAck()
	if ack == nil || !ack.GetSuccess() {
		return status.Errorf(codes.Aborted, "Candidate failed to restore snapshot: %s", ack.GetError())
	}
	return nil
}

// awaitLeadershipTransfer is called by the candidate if it restored the
// snapshot, but lost its connection to the leader before learning whether
// leadership was transferred.
//
// The leader's CAS is not canceled when the connection is lost, so the Lease
// still naming the old leader doesn't mean that the transfer failed. If the
// candidate were to exit at that point, leadership could subsequently be
// transferred to it. Keep reading the Lease until the leader must have
// determined the outcome.
//
// FencePendingTransfer can't be used to resolve this sooner. Only the
// coordinator of the Lease's holder is able to invalidate a transfer.
func awaitLeadershipTransfer(ctx context.Context, coordinatorClient coordinator.CoordinatorClient, selfLeaderID string, leaseEpoch uint64) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), handoverTransferLeadershipTimeout+handoverResolveTimeout)
	defer cancel()
	for {
		current, err := coordinatorClient.GetLeadership(ctx, &coordinator.GetLeadershipRequest{})
		if err == nil && current.GetLeaseEpoch() > leaseEpoch {
			if leaderID := current.GetLeader().GetLeaderId(); leaderID != selfLeaderID {
				return status.Errorf(codes.Aborted, "Leadership was transferred to %#v", leaderID)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			if err == nil {
				err = status.Error(codes.DeadlineExceeded, "Leadership was not transferred")
			}
			return err
		case <-time.After(handoverResolveInterval):
		}
	}
}

// ExecuteTakeOver connects from candidate N to current leader O,
// pulls and restores the build queue snapshot, waits for O to transfer
// leadership, and transitions gate to GateRoleLeader. coordinatorClient
// resolves the authoritative outcome if O's final response is lost.
//
// peerTimeout is the same value the leader passes to NewHandoverServer; it
// bounds each peer-wait phase on the leader side. The candidate's overall
// deadline is sized to the leader's worst-case total (two peerTimeout windows
// plus the CAS window) so that the candidate never gives up while the leader
// still considers the handover in progress. A non-positive value falls back
// to DefaultHandoverPeerTimeout, matching NewHandoverServer.
func ExecuteTakeOver(
	ctx context.Context,
	gate *LeaderGate,
	dialer EndpointDialer,
	coordinatorClient coordinator.CoordinatorClient,
	selfEndpoints *schedulerhandover.LeaderEndpoints,
	leaderEndpoints *schedulerhandover.LeaderEndpoints,
	leaseEpoch uint64,
	peerTimeout time.Duration,
) error {
	if peerTimeout <= 0 {
		peerTimeout = DefaultHandoverPeerTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, handoverCandidateTimeout(peerTimeout))
	defer cancel()
	if leaderEndpoints == nil || leaderEndpoints.GetHandoverEndpoint() == "" {
		return status.Error(codes.InvalidArgument, "Current leader handover endpoint is empty")
	}
	conn, err := dialer(leaderEndpoints.GetHandoverEndpoint())
	if err != nil {
		return util.StatusWrapf(err, "Failed to dial leader handover endpoint %#v", leaderEndpoints.GetHandoverEndpoint())
	}
	handoverClient := schedulerhandover.NewHandoverClient(conn)

	stream, err := handoverClient.TakeOver(ctx)
	if err != nil {
		return util.StatusWrap(err, "Failed to start TakeOver stream")
	}
	defer func() {
		_ = stream.CloseSend()
	}()

	if err := stream.Send(&schedulerhandover.HandoverClientToLeader{
		Message: &schedulerhandover.HandoverClientToLeader_Begin{
			Begin: &schedulerhandover.HandoverClientToLeader_BeginRequest{
				Candidate:     selfEndpoints,
				ExpectedEpoch: leaseEpoch,
			},
		},
	}); err != nil {
		return util.StatusWrap(err, "Failed to send BeginRequest")
	}

	var buf bytes.Buffer
	var lastChunk *schedulerhandover.HandoverLeaderToClient_SnapshotChunk
	for {
		msg, err := stream.Recv()
		if err != nil {
			return util.StatusWrap(err, "Failed to receive SnapshotChunk")
		}
		chunk := msg.GetSnapshotChunk()
		if chunk == nil {
			return status.Error(codes.Internal, "Unexpected message from leader during snapshot stream")
		}
		buf.Write(chunk.GetData())
		if chunk.GetIsLast() {
			lastChunk = chunk
			break
		}
	}

	// Report restore failures to the leader, so that it unfreezes its
	// queue immediately instead of waiting for its peer timeout.
	rejectSnapshot := func(err error) error {
		_ = stream.Send(&schedulerhandover.HandoverClientToLeader{
			Message: &schedulerhandover.HandoverClientToLeader_RestoredAck_{
				RestoredAck: &schedulerhandover.HandoverClientToLeader_RestoredAck{
					Success: false,
					Error:   err.Error(),
				},
			},
		})
		return err
	}
	var snap schedulerstate.Snapshot
	if err := proto.Unmarshal(buf.Bytes(), &snap); err != nil {
		return rejectSnapshot(util.StatusWrap(err, "Failed to unmarshal snapshot"))
	}
	if tasksCount, operationsCount := countSnapshotContents(&snap); tasksCount != lastChunk.GetTasksCount() || operationsCount != lastChunk.GetOperationsCount() {
		return rejectSnapshot(status.Errorf(
			codes.DataLoss,
			"Snapshot contains %d tasks and %d operations, while the leader announced %d tasks and %d operations",
			tasksCount, operationsCount, lastChunk.GetTasksCount(), lastChunk.GetOperationsCount(),
		))
	}
	if err := gate.BuildQueue().RestoreState(&snap); err != nil {
		return rejectSnapshot(util.StatusWrap(err, "Failed to restore snapshot state"))
	}

	if err := stream.Send(&schedulerhandover.HandoverClientToLeader{
		Message: &schedulerhandover.HandoverClientToLeader_RestoredAck_{
			RestoredAck: &schedulerhandover.HandoverClientToLeader_RestoredAck{
				Success: true,
			},
		},
	}); err != nil {
		return util.StatusWrap(err, "Failed to send RestoredAck")
	}

	msg, recvErr := stream.Recv()
	if recvErr != nil || msg.GetLeadershipTransferred() == nil || msg.GetLeadershipTransferred().GetEpoch() <= leaseEpoch {
		// The old leader may have committed but lost its response. Only a fresh
		// authoritative read can permit serving the restored snapshot.
		if coordinatorClient == nil {
			if recvErr != nil {
				return util.StatusWrap(recvErr, "Failed to confirm leadership transfer")
			}
			return status.Errorf(codes.Unavailable, "Leader did not confirm leadership transfer past epoch %d", leaseEpoch)
		}
		if err := awaitLeadershipTransfer(ctx, coordinatorClient, selfEndpoints.GetLeaderId(), leaseEpoch); err != nil {
			return status.Errorf(codes.Unavailable, "Leadership transfer was not confirmed: stream=%v, coordinator=%v", recvErr, err)
		}
	}
	gate.SetLeader(selfEndpoints)
	// Failure to acknowledge cannot undo a committed Lease transfer. O will
	// retire on EOF, and its Watch independently observes the new holder.
	_ = stream.Send(&schedulerhandover.HandoverClientToLeader{
		Message: &schedulerhandover.HandoverClientToLeader_Commit{
			Commit: &schedulerhandover.HandoverClientToLeader_CommitNotification{Committed: true},
		},
	})
	_ = stream.CloseSend()
	_, _ = stream.Recv()

	return nil
}

// RunCoordinatorLoop watches role updates from coordinatorClient, drives
// pull and push handovers on gate, invokes onReady once the initial role
// is established, and drains open relays upon ctx cancellation (SIGTERM).
// onDrain is called after leadership has been handed off, using the relay
// deadline. It must stop admission of new RPCs while preserving existing
// streams and the coordinator/peer connections needed to finish them.
//
// peerTimeout bounds the candidate side of a takeover and must match the
// value the leader uses for NewHandoverServer, so both sides schedule the
// same per-phase budget. The candidate's overall deadline is derived from
// it; see handoverCandidateTimeout.
func RunCoordinatorLoop(
	ctx context.Context,
	gate *LeaderGate,
	dialer EndpointDialer,
	coordinatorClient coordinator.CoordinatorClient,
	selfEndpoints *schedulerhandover.LeaderEndpoints,
	relayDrainPeriod time.Duration,
	peerTimeout time.Duration,
	onReady func(),
	onDrain func(context.Context) error,
) error {
	// Keep the role watch alive through SIGTERM handover and relay draining.
	// The coordinator is a dependency and remains running until we return.
	watchCtx, watchCancel := context.WithCancel(context.WithoutCancel(ctx))
	defer watchCancel()
	stream, err := coordinatorClient.Watch(watchCtx, &coordinator.WatchRequest{Self: selfEndpoints})
	if err != nil {
		gate.Fence(err)
		return util.StatusWrap(err, "Failed to start coordinator Watch")
	}
	type update struct {
		response *coordinator.WatchResponse
		err      error
	}
	updates := make(chan update)
	go func() {
		for {
			response, err := stream.Recv()
			select {
			case updates <- update{response, err}:
			case <-watchCtx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	var ready, hasLed, takingOver, shuttingDown bool
	var takeOverEpoch uint64
	var takeoverResult <-chan error
	var shutdownResult <-chan error
	shutdownSignal := ctx.Done()
	startDrain := func() {
		done := make(chan error, 1)
		shutdownResult = done
		go func() { done <- drainScheduler(gate, coordinatorClient, selfEndpoints, relayDrainPeriod, onDrain) }()
	}
	markReady := func() {
		if !ready && !shuttingDown {
			ready = true
			if onReady != nil {
				onReady()
			}
		}
	}
	fail := func(err error) error { gate.Fence(err); return err }
	for {
		select {
		case <-gate.failure:
			return gate.failureError()
		case <-shutdownSignal:
			shutdownSignal = nil
			shuttingDown = true
			if !takingOver {
				startDrain()
			}
		case err := <-shutdownResult:
			return err
		case err := <-takeoverResult:
			takeoverResult = nil
			takingOver = false
			if err != nil {
				// RestoreState mutates the candidate queue. Restart after a failed
				// attempt instead of ever restoring a second snapshot over it.
				return fail(util.StatusWrap(err, "Scheduler takeover failed"))
			}
			hasLed = true
			markReady()
			if shuttingDown {
				startDrain()
			}
		case next := <-updates:
			if next.err != nil {
				return fail(util.StatusWrap(next.err, "Coordinator Watch lost; fencing scheduler"))
			}
			resp := next.response
			switch resp.GetRole() {
			case coordinator.Role_LEADER:
				if takingOver || gate.Role() == GateRoleHandingOver {
					continue
				}
				if hasLed && gate.Role() != GateRoleLeader {
					return fail(status.Error(codes.FailedPrecondition, "Cannot regain leadership with stale queue state"))
				}
				gate.SetLeader(selfEndpoints)
				hasLed = true
				markReady()
			case coordinator.Role_FOLLOWER:
				if resp.GetLeader().GetClientEndpoint() == "" {
					return fail(status.Error(codes.Unavailable, "Coordinator fenced this scheduler"))
				}
				if takingOver {
					if resp.GetLeaseEpoch() > takeOverEpoch && resp.GetLeader().GetLeaderId() != selfEndpoints.GetLeaderId() {
						return fail(status.Error(codes.Aborted, "Leadership changed during takeover"))
					}
					continue
				}
				// The handover server releases parked calls after N acknowledges
				// activation. A Watch update must not release them prematurely.
				switch gate.Role() {
				case GateRoleHandingOver:
				case GateRoleRetired:
					gate.UpdateRetiredLeader(resp.GetLeader())
				default:
					gate.SetFollower(resp.GetLeader())
					markReady()
				}
			case coordinator.Role_TAKE_OVER:
				if takingOver || shuttingDown {
					continue
				}
				if hasLed {
					return fail(status.Error(codes.FailedPrecondition, "Cannot restore into a former leader's queue"))
				}
				takingOver = true
				takeOverEpoch = resp.GetLeaseEpoch()
				done := make(chan error, 1)
				takeoverResult = done
				go func() {
					done <- ExecuteTakeOver(watchCtx, gate, dialer, coordinatorClient, selfEndpoints, resp.GetLeader(), resp.GetLeaseEpoch(), peerTimeout)
				}()
			default:
				return fail(status.Error(codes.Unavailable, "Coordinator returned an unknown role"))
			}
		}
	}
}

func drainScheduler(gate *LeaderGate, client coordinator.CoordinatorClient, self *schedulerhandover.LeaderEndpoints, period time.Duration, onDrain func(context.Context) error) error {
	if period <= 0 {
		period = 29 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), period)
	defer cancel()
	// A single-replica deployment may need time for its replacement to
	// appear. Keep requesting a peer while leadership is still ours, but
	// don't flood the coordinator or the logs while waiting.
	var lastRequest time.Time
	var lastRequestError string
	for gate.Role() == GateRoleLeader || gate.Role() == GateRoleHandingOver {
		if gate.Role() == GateRoleLeader && time.Since(lastRequest) >= handoverRequestInterval {
			lastRequest = time.Now()
			requestCtx, requestCancel := context.WithTimeout(ctx, 5*time.Second)
			_, err := client.RequestHandover(requestCtx, &coordinator.RequestHandoverRequest{SelfId: self.GetLeaderId()})
			requestCancel()
			if err != nil && ctx.Err() == nil {
				if message := err.Error(); message != lastRequestError {
					log.Printf("Waiting for shutdown handover peer: %v", err)
					lastRequestError = message
				}
			} else {
				lastRequestError = ""
			}
		}
		select {
		case <-gate.failure:
			return gate.failureError()
		case <-ctx.Done():
			return nil
		case <-time.After(100 * time.Millisecond):
		}
	}
	if onDrain != nil {
		if err := onDrain(ctx); err != nil {
			log.Printf("gRPC relay drain did not complete: %v", err)
		}
	}
	if err := gate.WaitForRelays(ctx); err != nil {
		log.Printf("Relay drain period expired: %v", err)
	}
	return nil
}
