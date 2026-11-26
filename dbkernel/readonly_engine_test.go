package dbkernel_test

import (
	"context"
	"testing"
	"time"

	"github.com/ankur-anand/unisondb/dbkernel"
	"github.com/stretchr/testify/require"
)

// readOnlyConfig returns a config that opens the store for cross-process
// shared read-only access instead of taking the exclusive writer lock.
func readOnlyConfig() *dbkernel.EngineConfig {
	conf := dbkernel.NewDefaultEngineConfig()
	conf.SharedReadOnly = true
	return conf
}

// After a writer has closed, a read-only engine opens the directory, rebuilds
// its point-in-time view from the B-tree snapshot plus WAL replay, and reads
// every committed key back while rejecting writes.
func TestReadOnlyEngineReadsAfterWriterClose(t *testing.T) {
	baseDir := t.TempDir()
	namespace := "ro-beside-writer"

	writer, err := dbkernel.NewStorageEngine(baseDir, namespace, dbkernel.NewDefaultEngineConfig())
	require.NoError(t, err)

	keys := map[string]string{}
	for i := 0; i < 50; i++ {
		k := "key-" + string(rune('a'+i%26)) + string(rune('a'+(i/26)%26)) + string(rune('0'+i%10))
		v := "value-" + string(rune('0'+i%10))
		require.NoError(t, writer.PutKV([]byte(k), []byte(v)))
		keys[k] = v
	}

	// Flush memtables into the B-tree so the read-only engine can serve point
	// lookups from durable storage, not only the writer's in-memory tables.
	require.NoError(t, writer.Close(context.Background()))

	reader, err := dbkernel.NewStorageEngine(baseDir, namespace, readOnlyConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close(context.Background())) })

	for k, v := range keys {
		got, err := reader.GetKV([]byte(k))
		require.NoError(t, err)
		require.Equal(t, []byte(v), got)
	}

	// The read-only engine refuses every mutating path.
	require.ErrorIs(t, reader.PutKV([]byte("x"), []byte("y")), dbkernel.ErrEngineReadOnly)
	require.ErrorIs(t, reader.DeleteKV([]byte("x")), dbkernel.ErrEngineReadOnly)

	// A second read-only engine is allowed concurrently (shared locks).
	reader2, err := dbkernel.NewStorageEngine(baseDir, namespace, readOnlyConfig())
	require.NoError(t, err)
	require.NoError(t, reader2.Close(context.Background()))
}

// The dual-lock protocol keeps writer mutual exclusion and reader
// concurrency independent: a read-only engine holds reader.lock and does not
// conflict with writer.lock, while two writers still cannot own the directory
// at the same time.
func TestLockProtocolWritersAndReaders(t *testing.T) {
	baseDir := t.TempDir()
	namespace := "ro-blocks-writer"

	writer, err := dbkernel.NewStorageEngine(baseDir, namespace, dbkernel.NewDefaultEngineConfig())
	require.NoError(t, err)
	require.NoError(t, writer.PutKV([]byte("k"), []byte("v")))
	require.NoError(t, writer.Close(context.Background()))

	reader, err := dbkernel.NewStorageEngine(baseDir, namespace, readOnlyConfig())
	require.NoError(t, err)

	// A reader holds only reader.lock; a second writer still cannot start while
	// the FIRST writer is alive, but here no writer is running. The guarantee
	// that matters is two writers never coexist, verified next.
	secondWriter, err := dbkernel.NewStorageEngine(baseDir, namespace, dbkernel.NewDefaultEngineConfig())
	require.NoError(t, err, "reader.lock must not block an independent writer.lock")

	_, err = dbkernel.NewStorageEngine(baseDir, namespace, dbkernel.NewDefaultEngineConfig())
	require.ErrorIs(t, err, dbkernel.ErrDatabaseDirInUse, "two writers must never coexist")

	// The reader stays usable while the new writer is open.
	v, err := reader.GetKV([]byte("k"))
	require.NoError(t, err)
	require.Equal(t, []byte("v"), v)

	// The writer shutdown waits (via reader.lock) for attached readers, so
	// release the read-only engine before closing the writer.
	require.NoError(t, reader.Close(context.Background()))
	require.NoError(t, secondWriter.Close(context.Background()))
}

// A writer cannot open a directory that another live writer already owns.
func TestTwoWritersRejected(t *testing.T) {
	baseDir := t.TempDir()
	namespace := "two-writers"

	writer, err := dbkernel.NewStorageEngine(baseDir, namespace, dbkernel.NewDefaultEngineConfig())
	require.NoError(t, err)

	_, err = dbkernel.NewStorageEngine(baseDir, namespace, dbkernel.NewDefaultEngineConfig())
	require.ErrorIs(t, err, dbkernel.ErrDatabaseDirInUse)

	require.NoError(t, writer.Close(context.Background()))
}

// While a read-only engine is attached, a writer closing must wait for the
// reader to release its shared reader lock before the writer finishes
// shutdown. Once the reader leaves, the writer's Close returns promptly. This
// is what keeps the shared directory from being cleaned out under a live
// read-only process.
func TestWriterCloseWaitsForAttachedReader(t *testing.T) {
	baseDir := t.TempDir()
	namespace := "close-waits"

	writer, err := dbkernel.NewStorageEngine(baseDir, namespace, dbkernel.NewDefaultEngineConfig())
	require.NoError(t, err)
	require.NoError(t, writer.PutKV([]byte("k"), []byte("v")))

	reader, err := dbkernel.NewStorageEngine(baseDir, namespace, readOnlyConfig())
	require.NoError(t, err)

	closed := make(chan error, 1)
	go func() { closed <- writer.Close(context.Background()) }()

	// The writer cannot finish shutdown while the reader is still attached.
	select {
	case <-closed:
		t.Fatal("writer closed while a read-only process was still attached")
	case <-time.After(300 * time.Millisecond):
	}

	require.NoError(t, reader.Close(context.Background()))

	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("writer Close did not return after the reader released")
	}
}

// Opening a non-existent directory read-only fails rather than creating it.
func TestReadOnlyEngineRejectsMissingDirectory(t *testing.T) {
	_, err := dbkernel.NewStorageEngine(t.TempDir(), "never-created", readOnlyConfig())
	require.Error(t, err)
}

// The shared read-only path must work with both B-tree backends. bbolt takes
// its file lock in shared mode when read-only, so it can attach while the
// writer process keeps the data file open for writing.
func TestSharedReadOnlyWithBoltBackend(t *testing.T) {
	for _, backend := range []dbkernel.DBEngine{dbkernel.LMDBEngine, dbkernel.BoltDBEngine} {
		t.Run(string(backend), func(t *testing.T) {
			baseDir := t.TempDir()
			namespace := "ro-backend"

			writerConf := dbkernel.NewDefaultEngineConfig()
			writerConf.DBEngine = backend
			writer, err := dbkernel.NewStorageEngine(baseDir, namespace, writerConf)
			require.NoError(t, err)
			require.NoError(t, writer.PutKV([]byte("k1"), []byte("v1")))
			require.NoError(t, writer.PutKV([]byte("k2"), []byte("v2")))
			require.NoError(t, writer.Close(context.Background()))

			readerConf := dbkernel.NewDefaultEngineConfig()
			readerConf.DBEngine = backend
			readerConf.SharedReadOnly = true
			reader, err := dbkernel.NewStorageEngine(baseDir, namespace, readerConf)
			require.NoError(t, err)
			require.True(t, reader.IsSharedReadOnly())

			v1, err := reader.GetKV([]byte("k1"))
			require.NoError(t, err)
			require.Equal(t, []byte("v1"), v1)
			v2, err := reader.GetKV([]byte("k2"))
			require.NoError(t, err)
			require.Equal(t, []byte("v2"), v2)

			// The WAL is opened read-only for backup/export style scanning.
			walReader, err := reader.NewReader()
			require.NoError(t, err)
			records := 0
			for {
				_, _, nextErr := walReader.Next()
				if nextErr != nil {
					break
				}
				records++
			}
			walReader.Close()
			require.Greater(t, records, 0)

			require.NoError(t, reader.Close(context.Background()))
		})
	}
}
