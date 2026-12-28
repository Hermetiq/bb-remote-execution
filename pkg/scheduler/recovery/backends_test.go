package recovery_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/buildbarn/bb-remote-execution/pkg/scheduler/recovery"
	jetstreamstorage "github.com/buildbarn/bb-remote-execution/pkg/scheduler/recovery/jetstream"
	"github.com/google/uuid"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

type backendTarget struct {
	journal   string
	snapshots string
}

type stores struct {
	journal   recovery.Journal
	snapshots recovery.SnapshotStore
}

// Only the fixture knows how to provision and open each backend. The
// scheduler subprocess and its successor open independent connections.
func withBackends(t *testing.T, run func(*testing.T, backendTarget)) {
	t.Helper()
	for _, fixture := range []struct {
		name           string
		localSnapshots bool
	}{
		{"JetStream", false},
		{"JetStreamWithDirectorySnapshots", true},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			s, err := server.NewServer(&server.Options{
				Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(),
				NoLog: true, NoSigs: true,
			})
			require.NoError(t, err)
			s.Start()
			t.Cleanup(s.Shutdown)
			require.True(t, s.ReadyForConnections(5*time.Second))
			js := connectJetStream(t, s.ClientURL())
			target := backendTarget{journal: s.ClientURL(), snapshots: s.ClientURL()}
			if fixture.localSnapshots {
				target.snapshots = t.TempDir()
			} else {
				_, err = js.CreateObjectStore(t.Context(), jetstream.ObjectStoreConfig{Bucket: "CHECKPOINTS", Storage: jetstream.FileStorage})
				require.NoError(t, err)
			}
			_, err = js.CreateStream(t.Context(), jetstream.StreamConfig{
				Name: "WAL", Subjects: []string{"wal.*"}, Storage: jetstream.FileStorage, Discard: jetstream.DiscardNew,
			})
			require.NoError(t, err)
			run(t, target)
		})
	}
	t.Run("Directory", func(t *testing.T) {
		dir := t.TempDir()
		run(t, backendTarget{journal: dir, snapshots: dir})
	})
}

func connectJetStream(t *testing.T, url string) jetstream.JetStream {
	t.Helper()
	nc, err := nats.Connect(url, nats.NoReconnect())
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	return js
}

func openStores(t *testing.T, target backendTarget) stores {
	t.Helper()
	var storage stores
	if strings.HasPrefix(target.journal, "nats://") {
		js := connectJetStream(t, target.journal)
		stream, err := js.Stream(t.Context(), "WAL")
		require.NoError(t, err)
		storage.journal = jetstreamstorage.NewJournal(js, stream, "wal")
	} else {
		storage.journal = openDirectory(t, target.journal)
	}
	if strings.HasPrefix(target.snapshots, "nats://") {
		js := connectJetStream(t, target.snapshots)
		bucket, err := js.ObjectStore(t.Context(), "CHECKPOINTS")
		require.NoError(t, err)
		storage.snapshots = jetstreamstorage.NewSnapshotStore(bucket)
	} else {
		storage.snapshots = openDirectory(t, target.snapshots)
	}
	return storage
}

func openDirectory(t *testing.T, path string) *testDirectory {
	t.Helper()
	root, err := os.OpenRoot(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = root.Close() })
	return &testDirectory{root: root}
}

// testDirectory survives a scheduler subprocess exit. It deliberately
// provides no replication or protection against a host or disk failure.
type testDirectory struct {
	root *os.Root
}

type fileRecord struct {
	Term uint64
	Data []byte
}

func recordName(sequence uint64) string { return fmt.Sprintf("%d.record", sequence) }

func (d *testDirectory) Tail(ctx context.Context) (uint64, error) {
	for i := uint64(1); ; i++ {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if _, err := d.root.Stat(recordName(i)); errors.Is(err, os.ErrNotExist) {
			return i - 1, nil
		} else if err != nil {
			return 0, err
		}
	}
}

func (d *testDirectory) Claim(ctx context.Context, tail uint64, data []byte) (recovery.Position, error) {
	actual, err := d.Tail(ctx)
	if err != nil {
		return recovery.Position{}, err
	}
	if tail != actual {
		return recovery.Position{}, recovery.ErrConflict
	}
	return d.append(ctx, recovery.Position{Sequence: tail + 1, Term: tail + 1}, data)
}

func (d *testDirectory) Append(ctx context.Context, after recovery.Position, data []byte) (recovery.Position, error) {
	if after.Term == 0 {
		return recovery.Position{}, recovery.ErrConflict
	}
	previous, err := d.read(ctx, after.Sequence)
	if errors.Is(err, os.ErrNotExist) || (err == nil && previous.Term != after.Term) {
		return recovery.Position{}, recovery.ErrConflict
	}
	if err != nil {
		return recovery.Position{}, err
	}
	after.Sequence++
	return d.append(ctx, after, data)
}

func (d *testDirectory) append(ctx context.Context, position recovery.Position, data []byte) (recovery.Position, error) {
	bytes, err := json.Marshal(fileRecord{Term: position.Term, Data: data})
	if err != nil {
		return recovery.Position{}, err
	}
	tmp, err := d.Put(ctx, bytes)
	if err != nil {
		return recovery.Position{}, err
	}
	defer d.root.Remove(tmp)
	// Publish the complete record only if no other writer took this slot.
	if err := d.root.Link(tmp, recordName(position.Sequence)); errors.Is(err, os.ErrExist) {
		return recovery.Position{}, recovery.ErrConflict
	} else if err != nil {
		return recovery.Position{}, err
	}
	return position, nil
}

func (d *testDirectory) read(ctx context.Context, sequence uint64) (fileRecord, error) {
	data, err := d.Get(ctx, recordName(sequence))
	if err != nil {
		return fileRecord{}, err
	}
	var record fileRecord
	err = json.Unmarshal(data, &record)
	return record, err
}

func (d *testDirectory) Read(ctx context.Context, sequence uint64) ([]byte, error) {
	record, err := d.read(ctx, sequence)
	return record.Data, err
}

func (d *testDirectory) Put(ctx context.Context, data []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	name := uuid.NewString()
	return name, d.root.WriteFile(name, data, 0o600)
}

func (d *testDirectory) Get(ctx context.Context, reference string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return d.root.ReadFile(reference)
}

func TestRecoveryStorage(t *testing.T) {
	withBackends(t, func(t *testing.T, target backendTarget) {
		ctx := t.Context()
		old, next := openStores(t, target), openStores(t, target)
		first, err := old.snapshots.Put(ctx, []byte("first"))
		require.NoError(t, err)
		second, err := next.snapshots.Put(ctx, []byte("second"))
		require.NoError(t, err)
		require.NotEqual(t, first, second)
		checkpoint, err := next.snapshots.Get(ctx, first)
		require.NoError(t, err)
		require.Equal(t, "first", string(checkpoint))

		_, err = old.journal.Append(ctx, recovery.Position{}, []byte("unclaimed"))
		require.ErrorIs(t, err, recovery.ErrConflict)
		pos, err := old.journal.Claim(ctx, 0, []byte("A"))
		require.NoError(t, err)
		require.Equal(t, recovery.Position{Sequence: 1, Term: 1}, pos)
		committed, err := old.journal.Append(ctx, pos, []byte("assignment"))
		require.NoError(t, err)
		_, err = old.journal.Append(ctx, pos, []byte("wrong tail"))
		require.ErrorIs(t, err, recovery.ErrConflict)
		_, err = next.journal.Claim(ctx, pos.Sequence, []byte("outdated claim"))
		require.ErrorIs(t, err, recovery.ErrConflict)
		tail, err := next.journal.Tail(ctx)
		require.NoError(t, err)
		require.Equal(t, committed.Sequence, tail)
		claim, err := next.journal.Claim(ctx, tail, []byte("B"))
		require.NoError(t, err)
		require.Equal(t, recovery.Position{Sequence: 3, Term: 3}, claim)
		// Even guessing the exact new tail cannot revive an old writer.
		committed.Sequence = claim.Sequence
		_, err = old.journal.Append(ctx, committed, []byte("obsolete writer"))
		require.ErrorIs(t, err, recovery.ErrConflict)
		_, err = next.journal.Append(ctx, claim, []byte("completion"))
		require.NoError(t, err)
		for i, want := range []string{"A", "assignment", "B", "completion"} {
			got, err := next.journal.Read(ctx, uint64(i+1))
			require.NoError(t, err)
			require.Equal(t, want, string(got))
		}
		_, err = next.journal.Read(ctx, 5)
		require.Error(t, err)
	})
}
