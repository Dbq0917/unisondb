package dbkernel_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/ankur-anand/unisondb/dbkernel"
	"github.com/stretchr/testify/require"
)

// These env vars drive the re-executed helper test binary so the writer and
// reader roles run in separate OS processes, the only way to exercise the
// shared-vs-exclusive flock conflict the directory-occupancy protocol relies on.
const (
	envROEngineDir = "UNISONDB_ROENGINE_DIR"
	envROEngineJob = "UNISONDB_ROENGINE_JOB"
	envROEngineN   = "UNISONDB_ROENGINE_N"
)

// TestReadOnlyEngineCrossProcessHelper is the entry point for helper processes.
func TestReadOnlyEngineCrossProcessHelper(t *testing.T) {
	dir := os.Getenv(envROEngineDir)
	if dir == "" {
		t.Skip("subprocess helper")
	}
	n, err := strconv.Atoi(os.Getenv(envROEngineN))
	require.NoError(t, err)

	switch os.Getenv(envROEngineJob) {
	case "writer":
		runEngineWriter(t, dir, n)
	case "reader":
		runEngineReader(t, dir, n)
	default:
		t.Fatalf("unknown helper job %q", os.Getenv(envROEngineJob))
	}
}

func runEngineWriter(t *testing.T, baseDir string, n int) {
	namespace := "shared"
	engine, err := dbkernel.NewStorageEngine(baseDir, namespace, dbkernel.NewDefaultEngineConfig())
	require.NoError(t, err)

	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%05d", i)
		require.NoError(t, engine.PutKV([]byte(key), []byte("v")))
	}

	ready := filepath.Join(baseDir, "writer.ready")
	require.NoError(t, os.WriteFile(ready, []byte("ready"), 0o644))

	// Stay alive holding the exclusive writer lock until the parent releases us.
	for {
		if _, err := os.Stat(ready); os.IsNotExist(err) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	require.NoError(t, engine.Close(context.Background()))
}

func runEngineReader(t *testing.T, baseDir string, n int) {
	namespace := "shared"
	conf := dbkernel.NewDefaultEngineConfig()
	conf.SharedReadOnly = true

	engine, err := dbkernel.NewStorageEngine(baseDir, namespace, conf)
	require.NoError(t, err)
	defer func() { require.NoError(t, engine.Close(context.Background())) }()

	require.True(t, engine.IsReadOnly())

	// Every key the writer committed must be readable through the read-only
	// engine while the writer process is still alive and still writing. The
	// read path merges the read-only B-tree snapshot with the in-memory replay
	// of post-checkpoint WAL records.
	deadline := time.Now().Add(15 * time.Second)
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%05d", i)
		var lastErr error
		for time.Now().Before(deadline) {
			_, lastErr = engine.GetKV([]byte(key))
			if lastErr == nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		require.NoErrorf(t, lastErr, "read-only engine could not read %s beside live writer", key)
	}

	// Writes must be rejected in the read-only process.
	require.ErrorIs(t, engine.PutKV([]byte("no"), []byte("no")), dbkernel.ErrEngineReadOnly)
}

func startEngineHelper(t *testing.T, job, baseDir string, n int) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(os.Args[0],
		"-test.run=^TestReadOnlyEngineCrossProcessHelper$",
		"-test.v",
	)
	cmd.Env = append(os.Environ(),
		envROEngineDir+"="+baseDir,
		envROEngineJob+"="+job,
		envROEngineN+"="+strconv.Itoa(n),
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	require.NoError(t, cmd.Start())
	return cmd
}

// TestReadOnlyEngineCrossProcess verifies that a separate read-only process can
// open the same directory a live writer owns, read a complete and consistent
// view without slowing or blocking the writer, and still read after the writer
// process exits (the shared directory is never cleaned out from under it).
func TestReadOnlyEngineCrossProcess(t *testing.T) {
	baseDir := t.TempDir()
	const n = 100

	writer := startEngineHelper(t, "writer", baseDir, n)
	ready := filepath.Join(baseDir, "writer.ready")

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	writerDone := make(chan error, 1)
	go func() { writerDone <- writer.Wait() }()

	reader := startEngineHelper(t, "reader", baseDir, n)
	readerErr := make(chan error, 1)
	go func() { readerErr <- reader.Wait() }()

	select {
	case err := <-readerErr:
		require.NoError(t, err, "read-only process must read a complete view beside the live writer")
	case <-time.After(30 * time.Second):
		_ = reader.Process.Kill()
		t.Fatal("read-only process deadlocked or never finished")
	}

	// The writer must still be running: reads never blocked it.
	select {
	case <-writerDone:
		t.Fatal("writer exited while the read-only process was attached")
	default:
	}

	// Let the writer exit. The directory and its data must remain on disk.
	require.NoError(t, os.Remove(ready))
	select {
	case err := <-writerDone:
		require.NoError(t, err)
	case <-time.After(15 * time.Second):
		_ = writer.Process.Kill()
		t.Fatal("writer did not shut down after the reader released")
	}

	entries, err := os.ReadDir(baseDir)
	require.NoError(t, err)
	require.NotEmpty(t, entries, "writer exit must not clean out the shared directory")

	// A fresh read-only process still reads the full dataset after writer exit.
	after := startEngineHelper(t, "reader", baseDir, n)
	require.NoError(t, after.Wait(), "read-only process must still read after writer exit")
}
