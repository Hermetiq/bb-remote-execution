// Package jetstream adapts an existing JetStream stream and Object Store
// bucket to the scheduler's recovery interfaces.
package jetstream

import (
	"context"
	"errors"
	"fmt"

	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/recovery"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
)

type journal struct {
	js     jetstream.JetStream
	stream jetstream.Stream
	prefix string
}

// NewJournal binds a dedicated stream covering prefix.term and prefix.record.
// The server must support checking a different subject's last sequence.
func NewJournal(js jetstream.JetStream, stream jetstream.Stream, prefix string) recovery.Journal {
	return &journal{js: js, stream: stream, prefix: prefix}
}

func (j *journal) Tail(ctx context.Context) (uint64, error) {
	info, err := j.stream.Info(ctx)
	if err != nil {
		return 0, err
	}
	return info.State.LastSeq, nil
}

func (j *journal) Claim(ctx context.Context, expectedTail uint64, record []byte) (recovery.Position, error) {
	return j.publish(ctx, recovery.Position{Sequence: expectedTail}, record)
}

func (j *journal) Append(ctx context.Context, after recovery.Position, record []byte) (recovery.Position, error) {
	if after.Term == 0 || after.Term > after.Sequence {
		return recovery.Position{}, recovery.ErrConflict
	}
	return j.publish(ctx, after, record)
}

func (j *journal) publish(ctx context.Context, after recovery.Position, record []byte) (recovery.Position, error) {
	opts := []jetstream.PublishOpt{
		jetstream.WithExpectStream(j.stream.CachedInfo().Config.Name),
		jetstream.WithExpectLastSequence(after.Sequence),
	}
	subject := j.prefix + ".term"
	if after.Term != 0 {
		opts = append(opts, jetstream.WithExpectLastSequenceForSubject(after.Term, subject))
		subject = j.prefix + ".record"
	}
	ack, err := j.js.Publish(ctx, subject, record, opts...)
	if err != nil {
		var apiErr *jetstream.APIError
		if errors.As(err, &apiErr) && (apiErr.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence || apiErr.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequenceConstant) {
			return recovery.Position{}, fmt.Errorf("%w: %v", recovery.ErrConflict, err)
		}
		return recovery.Position{}, err
	}
	if ack.Sequence != after.Sequence+1 {
		return recovery.Position{}, fmt.Errorf("unexpected journal sequence %d after %d", ack.Sequence, after.Sequence)
	}
	after.Sequence = ack.Sequence
	if after.Term == 0 {
		after.Term = ack.Sequence
	}
	return after, nil
}

func (j *journal) Read(ctx context.Context, sequence uint64) ([]byte, error) {
	msg, err := j.stream.GetMsg(ctx, sequence)
	if err != nil {
		return nil, err
	}
	return msg.Data, nil
}

type snapshots struct {
	bucket jetstream.ObjectStore
}

// NewSnapshotStore keeps each checkpoint under a separate object name.
func NewSnapshotStore(bucket jetstream.ObjectStore) recovery.SnapshotStore {
	return &snapshots{bucket: bucket}
}

func (s *snapshots) Put(ctx context.Context, data []byte) (string, error) {
	id, err := uuid.NewRandom()
	if err != nil {
		return "", err
	}
	if _, err := s.bucket.PutBytes(ctx, id.String(), data); err != nil {
		return "", err
	}
	return id.String(), nil
}

func (s *snapshots) Get(ctx context.Context, reference string) ([]byte, error) {
	return s.bucket.GetBytes(ctx, reference)
}
