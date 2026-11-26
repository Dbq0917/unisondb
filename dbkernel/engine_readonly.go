package dbkernel

import (
	"errors"
	"fmt"
	"io"

	"github.com/ankur-anand/unisondb/dbkernel/internal/wal"
	"github.com/ankur-anand/unisondb/pkg/walfs"
	"github.com/ankur-anand/unisondb/schemas/logrecord"
)

// replayWALIntoMemTable builds the read-only engine's point-in-time view.
//
// The B-tree already holds every record up to and including the durable
// checkpoint. A read-only process must not replay into the B-tree (it owns no
// write permission), so it reads the WAL from the checkpoint and applies each
// committed record only to its in-memory memtable overlay. Reads then merge
// that overlay over the read-only B-tree snapshot. Nothing on disk is changed.
//
// Each segment the WAL reader touches is pinned cross-process, so the writer
// cannot reclaim a record while it is being replayed. If a pin fails because
// the view was already reclaimed, the error surfaces as walfs.ErrReaderPinLost
// and the caller reopens from a fresh snapshot.
func (e *Engine) replayWALIntoMemTable() error {
	checkpoint, err := e.GetWalCheckPoint()
	if err != nil {
		return fmt.Errorf("read-only checkpoint load failed: %w", err)
	}

	var start *wal.Offset
	if checkpoint != nil && checkpoint.Pos != nil {
		pos := *checkpoint.Pos
		start = &pos
	}

	var reader *wal.Reader
	if start == nil {
		reader, err = e.walIO.NewReader()
	} else {
		reader, err = e.walIO.NewReaderWithStart(start)
	}
	if err != nil {
		return fmt.Errorf("read-only WAL replay open failed: %w", err)
	}
	defer reader.Close()

	var lastOffset *wal.Offset
	for {
		value, pos, nextErr := reader.Next()
		if nextErr != nil {
			if errors.Is(nextErr, io.EOF) || errors.Is(nextErr, wal.ErrNoNewData) {
				break
			}
			return fmt.Errorf("read-only WAL replay failed: %w", nextErr)
		}

		record := logrecord.GetRootAsLogRecord(value, 0)
		position := pos
		if applyErr := e.applyLogRecord(record, &position); applyErr != nil {
			return fmt.Errorf("read-only WAL apply failed at %v: %w", pos, applyErr)
		}
		lastOffset = &position
	}

	if lastOffset != nil {
		e.currentOffset.Store(lastOffset)
	} else if checkpoint != nil && checkpoint.Pos != nil {
		pos := *checkpoint.Pos
		e.currentOffset.Store(&pos)
	}
	return nil
}

// IsReadOnly reports whether the engine rejects writes. It is true both for
// exclusive local replicas (ReadOnly) and cross-process shared read-only
// replicas (SharedReadOnly).
func (e *Engine) IsReadOnly() bool {
	return e.readOnly
}

// IsSharedReadOnly reports whether the engine opened the directory as a
// cross-process read-only replica beside a live writer, without taking the
// exclusive writer lock or mutating any data file.
func (e *Engine) IsSharedReadOnly() bool {
	return e.sharedReadOnly
}

// ViewReclaimed reports whether this read-only engine's point-in-time view has
// been invalidated because the writer reclaimed a WAL segment the engine still
// needed. It always returns false for a read-write engine. A true result means
// callers must reopen the engine from a fresh snapshot instead of continuing to
// read, avoiding exposure of a half-record across a removed segment.
func (e *Engine) ViewReclaimed() bool {
	if !e.sharedReadOnly {
		return false
	}
	return e.walIO.WAL().ViewReclaimed()
}

// ErrReadOnlyViewReclaimed is exported for callers that want to distinguish a
// fenced snapshot from ordinary read errors.
var ErrReadOnlyViewReclaimed = walfs.ErrReaderPinLost
