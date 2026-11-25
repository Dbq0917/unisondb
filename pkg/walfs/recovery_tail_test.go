package walfs

import (
	"bytes"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func flipByte(t *testing.T, path string, off int64) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	defer f.Close()
	b := make([]byte, 1)
	_, err = f.ReadAt(b, off)
	require.NoError(t, err)
	b[0] ^= 0xFF
	_, err = f.WriteAt(b, off)
	require.NoError(t, err)
}

func readAllRecords(w *WALog) ([]string, error) {
	r := w.NewReader()
	defer r.Close()
	var out []string
	for {
		d, _, err := r.Next()
		if errors.Is(err, io.EOF) || errors.Is(err, ErrNoNewData) {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		out = append(out, string(d))
	}
}

// A crash can persist a later record while an earlier one is torn (page
// write-back order is not guaranteed). Recovery keeps the valid prefix; the
// stale record after it must not reconnect once a same-size rewrite lands.
func TestRecoveryTailCannotResurrectRecords(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWALog(dir, ".wal")
	require.NoError(t, err)
	var pos []RecordPosition
	for i, p := range []string{"rec-1-old", "rec-2-old", "rec-3-old"} {
		rp, err := w.Write([]byte(p), uint64(i+1))
		require.NoError(t, err)
		pos = append(pos, rp)
	}
	require.NoError(t, w.Close())
	// Crash image: record 2 torn, record 3 persisted.
	flipByte(t, SegmentFileName(dir, ".wal", 1), pos[1].Offset)

	w, err = NewWALog(dir, ".wal")
	require.NoError(t, err)
	_, last := w.GetBounds()
	require.Equal(t, uint64(1), last, "recovery keeps only the valid prefix")
	_, err = w.Write([]byte("rec-2-new"), 2)
	require.NoError(t, err)
	require.NoError(t, w.Close())

	w, err = NewWALog(dir, ".wal")
	require.NoError(t, err)
	defer w.Close()
	_, last = w.GetBounds()
	got, err := readAllRecords(w)
	require.NoError(t, err)
	require.Equal(t, uint64(2), last, "stale record resurrected: %q", got)
	require.Equal(t, []string{"rec-1-old", "rec-2-new"}, got)
}

// A corrupt record inside a sealed segment is reported by the reader rather
// than skipped; the footer still indexes every record the header promises.
func TestSealedRecordCorruptionIsLoud(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWALog(dir, ".wal")
	require.NoError(t, err)
	var pos []RecordPosition
	for i, p := range []string{"rec-1", "rec-2", "rec-3"} {
		rp, err := w.Write([]byte(p), uint64(i+1))
		require.NoError(t, err)
		pos = append(pos, rp)
	}
	require.NoError(t, w.RotateSegment())
	_, err = w.Write([]byte("rec-4"), 4)
	require.NoError(t, err)
	require.NoError(t, w.Close())

	flipByte(t, SegmentFileName(dir, ".wal", 1), pos[1].Offset+recordHeaderSize) // payload of rec-2

	w, err = NewWALog(dir, ".wal")
	require.NoError(t, err)
	defer w.Close()
	first, last := w.GetBounds()
	require.Equal(t, uint64(1), first)
	require.Equal(t, uint64(4), last)
	got3, err := w.PositionForIndex(3)
	require.NoError(t, err)
	require.Equal(t, pos[2], got3)
	records, err := readAllRecords(w)
	require.ErrorIs(t, err, ErrInvalidCRC)
	require.Equal(t, []string{"rec-1"}, records)
}

// Recovery rewrites the active segment's header count to the valid prefix, so
// the footer written when it is later sealed agrees with the header.
func TestRecoveredCountSurvivesSeal(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWALog(dir, ".wal")
	require.NoError(t, err)
	var pos []RecordPosition
	for i, p := range []string{"rec-1", "rec-2", "rec-3"} {
		rp, err := w.Write([]byte(p), uint64(i+1))
		require.NoError(t, err)
		pos = append(pos, rp)
	}
	require.NoError(t, w.Close())
	flipByte(t, SegmentFileName(dir, ".wal", 1), pos[2].Offset) // lose rec-3 at the "crash"

	w, err = NewWALog(dir, ".wal")
	require.NoError(t, err)
	require.NoError(t, w.RotateSegment())
	_, err = w.Write([]byte("rec-3-new"), 3)
	require.NoError(t, err)
	require.NoError(t, w.Close())

	w, err = NewWALog(dir, ".wal")
	require.NoError(t, err)
	defer w.Close()
	first, last := w.GetBounds()
	require.Equal(t, uint64(1), first)
	require.Equal(t, uint64(3), last)
	got, err := readAllRecords(w)
	require.NoError(t, err)
	require.Equal(t, []string{"rec-1", "rec-2", "rec-3-new"}, got)
}

func countRecoveryScans(t *testing.T) *int {
	t.Helper()
	var scans int
	segmentRecoveryScanHook = func(*Segment) { scans++ }
	t.Cleanup(func() { segmentRecoveryScanHook = nil })
	return &scans
}

func TestFullSegmentRecoveryUsesValidatedTailWithoutScan(t *testing.T) {
	const size = 1 << 20
	dir := t.TempDir()
	seg, err := OpenSegmentFile(dir, ".wal", 1, WithSegmentSize(size))
	require.NoError(t, err)

	payload := bytes.Repeat([]byte("x"), 128)
	var count uint64
	for !seg.WillExceed(len(payload)) {
		_, err := seg.Write(payload, count+1)
		require.NoError(t, err)
		count++
	}
	end := seg.WriteOffset()
	require.Greater(t, end, int64(size/2), "test should fill most of the segment")
	require.NoError(t, seg.Close())

	scans := countRecoveryScans(t)
	reopened, err := OpenSegmentFile(dir, ".wal", 1, WithSegmentSize(size))
	require.NoError(t, err)
	require.Zero(t, *scans, "a valid tail must not trigger a full scan")
	require.Equal(t, end, reopened.WriteOffset())
	require.Equal(t, int64(count), reopened.GetEntryCount())
	require.Equal(t, count, reopened.indexedCount())

	reader := reopened.NewReader()
	defer reader.Close()
	var read uint64
	for {
		_, _, err := reader.Next()
		if errors.Is(err, io.EOF) || errors.Is(err, ErrNoNewData) {
			break
		}
		require.NoError(t, err)
		read++
	}
	require.Equal(t, count, read)
	require.NoError(t, reopened.Close())
}

func TestCorruptTailDescriptorFallsBackAndRepairs(t *testing.T) {
	const size = 64 << 10
	dir := t.TempDir()
	seg, err := OpenSegmentFile(dir, ".wal", 1, WithSegmentSize(size))
	require.NoError(t, err)
	for lsn := uint64(1); lsn <= 4; lsn++ {
		_, err := seg.Write([]byte("record"), lsn)
		require.NoError(t, err)
	}
	end := seg.WriteOffset()
	require.NoError(t, seg.Close())

	// Damage the descriptor head checksum.
	flipByte(t, SegmentFileName(dir, ".wal", 1), recordLimitFor(size)+36)

	scans := countRecoveryScans(t)
	reopened, err := OpenSegmentFile(dir, ".wal", 1, WithSegmentSize(size))
	require.NoError(t, err)
	require.Equal(t, 1, *scans, "an invalid tail must trigger one full scan")
	require.Equal(t, end, reopened.WriteOffset(), "fallback recovers the valid prefix")
	require.NoError(t, reopened.Close())

	*scans = 0
	reopened, err = OpenSegmentFile(dir, ".wal", 1, WithSegmentSize(size))
	require.NoError(t, err)
	require.Zero(t, *scans, "fallback should repair the descriptor for the next start")
	require.Equal(t, end, reopened.WriteOffset())
	require.NoError(t, reopened.Close())
}
