// Package recovery defines the storage contracts for one scheduler generation.
// The coordinator elects the writer. The journal fences its predecessors.
package recovery

import (
	"context"
	"errors"
)

// ErrConflict means another write or writer invalidated a precondition.
// Other errors may have an unknown commit outcome.
var ErrConflict = errors.New("scheduler journal position or writer changed")

// Position identifies an acknowledged prefix and the claim that owns it.
// Only Claim may change Term. Never refresh a stale writer from Tail.
type Position struct {
	Sequence uint64
	Term     uint64
}

// Journal orders opaque records, including writer claims, in a single
// contiguous sequence starting at 1. Successful writes must survive the
// failures covered by the backend's durability configuration.
type Journal interface {
	// Tail returns zero for an empty journal. Confirm leadership after
	// reading the tail and before attempting a claim.
	Tail(ctx context.Context) (uint64, error)

	// Claim appends a record only if the tail still matches. Its sequence
	// becomes the new writer term, invalidating all earlier positions.
	Claim(ctx context.Context, expectedTail uint64, record []byte) (Position, error)

	// Append must atomically check both the tail and the current term.
	// Claim and Append return ErrConflict on a failed precondition.
	Append(ctx context.Context, after Position, record []byte) (Position, error)

	// Read returns exactly the requested record. Missing records are errors.
	Read(ctx context.Context, sequence uint64) ([]byte, error)
}

// SnapshotStore holds immutable checkpoints. A checkpoint becomes eligible
// for recovery only when its opaque reference is committed to the journal.
type SnapshotStore interface {
	Put(ctx context.Context, data []byte) (reference string, err error)
	Get(ctx context.Context, reference string) ([]byte, error)
}
