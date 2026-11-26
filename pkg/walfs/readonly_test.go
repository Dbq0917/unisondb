package walfs

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// openWriter creates a small-segment writable WAL and writes n numbered
// records, leaving the directory on disk for a read-only WAL to attach to.
func openWriter(t *testing.T, dir string, n int) *WALog {
	t.Helper()
	w, err := NewWALog(dir, ".seg",
		WithMaxSegmentSize(1024),
		WithAutoCleanupPolicy(0, 1, 2, true),
	)
	require.NoError(t, err)
	for i := 1; i <= n; i++ {
		payload := make([]byte, 100)
		binary.LittleEndian.PutUint64(payload, uint64(i))
		_, err := w.Write(payload, uint64(i))
		require.NoError(t, err)
	}
	return w
}

// A read-only WAL attaches to a writer's directory without taking write access
// and reads every record the writer had durable at open time, in order.
func TestReadOnlyWALReadsConsistentPointInTime(t *testing.T) {
	dir := t.TempDir()
	writer := openWriter(t, dir, 40)
	defer writer.Close()

	reader, err := NewWALog(dir, ".seg", WithMaxSegmentSize(1024), WithReadOnly())
	require.NoError(t, err)
	defer reader.Close()
	require.True(t, reader.IsReadOnly())

	// Mutating calls are rejected rather than touching the writer's files.
	_, err = reader.Write(make([]byte, 8), 99)
	require.ErrorIs(t, err, ErrReadOnlyWAL)
	require.ErrorIs(t, reader.Sync(), ErrReadOnlyWAL)

	r := reader.NewReader()
	defer r.Close()
	prev := uint64(0)
	for {
		data, _, err := r.Next()
		if errors.Is(err, ErrNoNewData) || errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		prev++
		require.Equal(t, prev, lsnOf(data))
	}
	require.EqualValues(t, 40, prev)
}

// Read-only open never creates a WAL directory or a first segment.
func TestReadOnlyWALDoesNotCreateStorage(t *testing.T) {
	missing := t.TempDir() + "/does-not-exist"
	_, err := NewWALog(missing, ".seg", WithReadOnly())
	require.Error(t, err)

	empty := t.TempDir()
	_, err = NewWALog(empty, ".seg", WithReadOnly())
	require.ErrorIs(t, err, ErrSegmentNotFound)
}

// While a read-only reader holds a pin on the oldest segment, the writer's
// retention pass must not remove it. Releasing the pin lets the prefix go.
func TestReadOnlyPinBlocksCrossProcessRetention(t *testing.T) {
	dir := t.TempDir()
	writer := openWriter(t, dir, 40)
	defer writer.Close()
	require.GreaterOrEqual(t, len(writer.Segments()), 5)

	reader, err := NewWALog(dir, ".seg", WithMaxSegmentSize(1024), WithReadOnly())
	require.NoError(t, err)
	defer reader.Close()

	r := reader.NewReader()
	data, _, err := r.Next() // acquires the cross-process pin on segment 1
	require.NoError(t, err)
	require.EqualValues(t, 1, lsnOf(data))

	writer.MarkSegmentsForDeletion()
	before := segmentIDs(writer)
	writer.cleanPendingSegments(func(SegmentID) bool { return true })
	require.Equal(t, before, segmentIDs(writer),
		"writer retention must wait for the read-only process's pin")

	// The reader still sees the whole point-in-time view, in order.
	prev := lsnOf(data)
	for {
		next, _, err := r.Next()
		if errors.Is(err, ErrNoNewData) || errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		require.Equal(t, prev+1, lsnOf(next))
		prev = lsnOf(next)
	}
	require.EqualValues(t, 40, prev)

	r.Close() // releases the flock-backed pin
	writer.cleanPendingSegments(func(SegmentID) bool { return true })
	require.Less(t, len(segmentIDs(writer)), len(before),
		"after the reader releases its pin the prefix is reclaimed")
}

// A pin left behind by a crashed read-only process holds no flock and must not
// block retention forever.
func TestStaleReaderPinIsReclaimed(t *testing.T) {
	dir := t.TempDir()
	writer := openWriter(t, dir, 40)
	defer writer.Close()

	reader, err := NewWALog(dir, ".seg", WithMaxSegmentSize(1024), WithReadOnly())
	require.NoError(t, err)

	r := reader.NewReader()
	_, _, err = r.Next()
	require.NoError(t, err)
	pinPath := reader.pinRegistry.pinPath(1)
	require.FileExists(t, pinPath)

	// Release the in-process reader cleanly, then drop only its pin file's
	// lock holder by recreating an orphaned, unlocked pin file: this is the
	// on-disk state a crashed read-only process leaves behind.
	r.Close()
	require.NoError(t, reader.Close())

	before := segmentIDs(writer)
	require.NoError(t, os.WriteFile(pinPath, []byte("orphan"), 0o644))

	writer.MarkSegmentsForDeletion() // CleanupStale drops the orphaned pin
	writer.cleanPendingSegments(func(SegmentID) bool { return true })
	require.Less(t, len(segmentIDs(writer)), len(before))
}

// Once the writer reclaims a segment a read-only view depended on, the reader
// can ask the WAL whether its view is gone instead of reading a half-record.
func TestReadOnlyViewReclaimedFence(t *testing.T) {
	dir := t.TempDir()
	writer := openWriter(t, dir, 40)
	defer writer.Close()

	reader, err := NewWALog(dir, ".seg", WithMaxSegmentSize(1024), WithReadOnly())
	require.NoError(t, err)
	defer reader.Close()
	require.False(t, reader.ViewReclaimed())

	// Force a segment off disk behind the reader's back by deleting it through
	// the writer after removing any pin (no active reader here).
	oldest := (*writer.segmentSnapshot.Load())[0]
	require.True(t, writer.finishRemoval(oldest))
	delete(writer.segments, oldest.ID())
	writer.snapshotSegments()

	require.True(t, reader.ViewReclaimed())
}

// A read-only WAL captures a point-in-time view at open. Records the writer
// appends afterward must not appear in the reader's already-open snapshot, so
// a backup or export always sees one consistent cut rather than a moving tail.
func TestReadOnlySnapshotIsolationFromLaterWrites(t *testing.T) {
	dir := t.TempDir()
	writer := openWriter(t, dir, 10)
	defer writer.Close()

	reader, err := NewWALog(dir, ".seg", WithMaxSegmentSize(1024), WithReadOnly())
	require.NoError(t, err)
	defer reader.Close()

	// Writer keeps appending after the reader's snapshot was established.
	for i := 11; i <= 30; i++ {
		payload := make([]byte, 100)
		binary.LittleEndian.PutUint64(payload, uint64(i))
		_, err := writer.Write(payload, uint64(i))
		require.NoError(t, err)
	}

	r := reader.NewReader()
	defer r.Close()
	prev := uint64(0)
	for {
		data, _, err := r.Next()
		if errors.Is(err, ErrNoNewData) || errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		prev++
		require.Equal(t, prev, lsnOf(data))
	}
	require.EqualValues(t, 10, prev, "read-only snapshot must not observe records appended after open")
}
