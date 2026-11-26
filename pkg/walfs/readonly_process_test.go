package walfs

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Subprocess mode selector. The parent test re-executes the test binary and
// the helper test runs the writer or reader role inside a real OS process, so
// flock contention and pin files behave exactly as in production.
const (
	envROProcDir = "UNISONDB_ROPROC_DIR"
	envROProcJob = "UNISONDB_ROPROC_JOB"
	envROProcN   = "UNISONDB_ROPROC_N"
	envROProcOut = "UNISONDB_ROPROC_OUT"
)

// TestReadOnlyCrossProcessHelper is the entry point for re-executed helper
// processes. It skips when not running under the parent harness.
func TestReadOnlyCrossProcessHelper(t *testing.T) {
	dir := os.Getenv(envROProcDir)
	if dir == "" {
		t.Skip("subprocess helper")
	}
	n, err := strconv.Atoi(os.Getenv(envROProcN))
	require.NoError(t, err)

	switch os.Getenv(envROProcJob) {
	case "writer":
		runROWriterProcess(t, dir, n)
	case "reader":
		runROReaderProcess(t, dir, n)
	default:
		t.Fatalf("unknown helper job %q", os.Getenv(envROProcJob))
	}
}

// runROWriterProcess creates the WAL, writes n records, signals readiness, then
// stays alive holding the writer lock until the parent releases it.
func runROWriterProcess(t *testing.T, dir string, n int) {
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
	require.NoError(t, w.Sync())

	ready := os.Getenv(envROProcOut)
	require.NoError(t, os.WriteFile(ready, []byte("ready"), 0o644))

	// Hold the writer (exclusive) lock and the data until the parent asks us to
	// exit by removing the readiness file.
	for {
		if _, err := os.Stat(ready); errors.Is(err, os.ErrNotExist) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	require.NoError(t, w.Close())
}

// runROReaderProcess opens the same directory read-only while the writer is
// alive and verifies every record is intact and in order.
func runROReaderProcess(t *testing.T, dir string, n int) {
	ro, err := NewWALog(dir, ".seg", WithMaxSegmentSize(1024), WithReadOnly())
	require.NoError(t, err)
	defer ro.Close()

	r := ro.NewReader()
	defer r.Close()

	prev := uint64(0)
	for prev < uint64(n) {
		data, _, err := r.Next()
		if errors.Is(err, ErrNoNewData) || errors.Is(err, io.EOF) {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		require.NoError(t, err)
		prev++
		require.Equal(t, prev, lsnOf(data), "torn or out-of-order record read from live writer directory")
	}
	require.EqualValues(t, n, prev)

	// A second read-only handle in the same process is also allowed.
	ro2, err := NewWALog(dir, ".seg", WithMaxSegmentSize(1024), WithReadOnly())
	require.NoError(t, err)
	require.NoError(t, ro2.Close())
}

func startROHelper(t *testing.T, job, dir string, n int) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestReadOnlyCrossProcessHelper$", "-test.v")
	cmd.Env = append(os.Environ(),
		envROProcDir+"="+dir,
		envROProcJob+"="+job,
		envROProcN+"="+strconv.Itoa(n),
		envROProcOut+"="+filepathRO(t, dir),
	)
	require.NoError(t, cmd.Start())
	return cmd
}

func filepathRO(t *testing.T, dir string) string {
	t.Helper()
	return dir + "/writer.ready"
}

func waitForFile(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.Failf(t, "timed out waiting for file", path)
}

// TestReadOnlyCrossProcess is the parent-side scenario: a writer process owns
// the directory exclusively while a separate read-only process attaches, reads
// a complete and consistent view, and the writer keeps running unblocked.
func TestReadOnlyCrossProcess(t *testing.T) {
	dir := t.TempDir()
	const n = 60

	writer := startROHelper(t, "writer", dir, n)
	ready := filepathRO(t, dir)
	waitForFile(t, ready, 15*time.Second)
	writerDone := make(chan error, 1)
	go func() { writerDone <- writer.Wait() }()

	// The reader runs in its own process against the live writer directory.
	reader := startROHelper(t, "reader", dir, n)
	done := make(chan error, 1)
	go func() { done <- reader.Wait() }()

	select {
	case err := <-done:
		require.NoError(t, err, "read-only process must read a complete view beside the writer")
	case <-time.After(30 * time.Second):
		_ = reader.Process.Kill()
		t.Fatal("read-only process deadlocked or never finished")
	}

	// The writer was never blocked by the reader: it is still holding the lock.
	select {
	case <-writerDone:
		t.Fatal("writer exited while the reader was still attached")
	default:
	}

	// Releasing the reader lets the writer shut down cleanly; the directory and
	// its segment files must survive the writer exiting.
	_ = os.Remove(ready)
	select {
	case err := <-writerDone:
		require.NoError(t, err)
	case <-time.After(15 * time.Second):
		_ = writer.Process.Kill()
		t.Fatal("writer did not exit after the reader released")
	}
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.NotEmpty(t, entries, "writer exit must not remove the shared directory")

	// A fresh read-only process can still open the directory after the writer is
	// gone and read every record back.
	after := startROHelper(t, "reader", dir, n)
	require.NoError(t, after.Wait(), "read-only process must still read after writer exit")
}
