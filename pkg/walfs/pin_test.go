package walfs

import (
	"os"
	"testing"

	"github.com/gofrs/flock"
	"github.com/stretchr/testify/require"
)

// A shared (reader) lock and an exclusive (writer) lock on the same file must
// conflict, while two shared locks coexist. This is the cross-process invariant
// the directory-occupancy protocol relies on; flock coordinates through the
// kernel so it holds across separate processes too.
func TestPinLockSharedExclusiveConflict(t *testing.T) {
	dir := t.TempDir()
	registry := NewPinRegistry(dir)
	require.NoError(t, registry.ensure())

	// Simulate a read-only process holding a shared lock on a segment pin.
	readerPin := flock.New(registry.pinPath(7))
	locked, err := readerPin.TryRLock()
	require.NoError(t, err)
	require.True(t, locked)

	// A second reader can still take a shared lock.
	other := flock.New(registry.pinPath(7))
	ok, err := other.TryRLock()
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, other.Unlock())

	// The writer's exclusive acquisition must fail while the reader holds it.
	pinned, err := registry.IsPinned(7)
	require.NoError(t, err)
	require.True(t, pinned)

	// Once the reader leaves, the writer can take the exclusive lock and the
	// stale pin file is cleared.
	require.NoError(t, readerPin.Unlock())
	pinned, err = registry.IsPinned(7)
	require.NoError(t, err)
	require.False(t, pinned)
}

// Acquire returns a releaseable pin and Release removes the backing file.
func TestPinAcquireAndRelease(t *testing.T) {
	dir := t.TempDir()
	registry := NewPinRegistry(dir)
	require.NoError(t, registry.ensure())

	segmentPath := SegmentFileName(dir, ".seg", 3)
	require.NoError(t, os.WriteFile(segmentPath, []byte("seg"), 0o644))

	pin, err := registry.Acquire(3, segmentPath)
	require.NoError(t, err)
	require.FileExists(t, registry.pinPath(3))

	pinned, err := registry.IsPinned(3)
	require.NoError(t, err)
	require.True(t, pinned)

	require.NoError(t, pin.Release())
	_, err = os.Stat(registry.pinPath(3))
	require.True(t, os.IsNotExist(err))
}

// Acquiring a pin whose protected segment has vanished fails loudly instead of
// handing the reader a view it cannot complete.
func TestPinAcquireFailsWhenSegmentGone(t *testing.T) {
	dir := t.TempDir()
	registry := NewPinRegistry(dir)
	require.NoError(t, registry.ensure())

	missing := SegmentFileName(dir, ".seg", 9)
	_, err := registry.Acquire(9, missing)
	require.ErrorIs(t, err, ErrReaderPinLost)
}
