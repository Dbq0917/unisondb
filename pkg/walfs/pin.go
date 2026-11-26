package walfs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/gofrs/flock"
)

// pinDirName is the directory, next to the segment files, that holds the
// cross-process reader pins. It lives inside the WAL directory so the pins and
// the segments they protect share one lifetime: a reader still holding a pin
// keeps the whole directory reachable even after the writer has exited.
const pinDirName = "reader-pins"

var (
	// ErrReaderPinLost means another process (the writer) reclaimed a segment
	// this reader had pinned, so the reader's point-in-time view is no longer
	// fully readable. The reader must reopen from a fresh snapshot rather than
	// risk returning a half-record.
	ErrReaderPinLost = errors.New("read-only view was reclaimed by the writer; reopen from a new snapshot")
)

// PinRegistry coordinates WAL segment retention across processes.
//
// A read-only process cannot use in-memory reference counts to stop the writer
// process from deleting the segment it is reading. Instead each read-only
// reader creates one pin file per segment it touches and takes a shared flock
// on it. The writer takes an exclusive flock before deleting a segment; the
// lock only succeeds once every reader has released (or died and released via
// the kernel) its pin.
//
// The pin file is created O_EXCL before any data is read and removed when the
// reader is done. A crash leaves an empty file behind with no held lock, which
// the writer treats as a stale pin and removes; it never blocks retention.
type PinRegistry struct {
	dir string
}

// NewPinRegistry opens the pin registry inside a WAL directory. Read-only
// processes acquire shared pins through it; the writer tests them before
// deleting segments.
func NewPinRegistry(walDir string) *PinRegistry {
	return &PinRegistry{dir: filepath.Join(walDir, pinDirName)}
}

// pinPath returns the pin file path for a segment.
func (p *PinRegistry) pinPath(segID SegmentID) string {
	return filepath.Join(p.dir, fmt.Sprintf("%09d.pin", uint32(segID)))
}

// ensure creates the pin directory. It holds only cross-process lock files and
// never segment data, so a read-only process may create it without touching
// the bytes it is reading.
func (p *PinRegistry) ensure() error {
	if err := os.MkdirAll(p.dir, 0o755); err != nil {
		return fmt.Errorf("create reader pin directory: %w", err)
	}
	return nil
}

// prepare makes sure the pin directory exists. Both the writer (at open) and a
// read-only process (on its first pin) create it lazily.
func (p *PinRegistry) prepare() error {
	if _, err := os.Stat(p.dir); err != nil {
		if os.IsNotExist(err) {
			return p.ensure()
		}
		return err
	}
	return nil
}

// Acquire pins a segment for cross-process reading. It returns a Pin that must
// be released once the reader no longer needs the segment's mapped bytes.
// Acquiring a pin on a segment whose file has already been removed fails with
// ErrReaderPinLost so the reader never observes a torn view.
func (p *PinRegistry) Acquire(segID SegmentID, segmentPath string) (*Pin, error) {
	if err := p.prepare(); err != nil {
		return nil, err
	}

	path := p.pinPath(segID)
	// O_CREATE makes the pin file if a previous reader did not leave one; it
	// never modifies the segment data itself.
	if f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644); err != nil {
		return nil, fmt.Errorf("create reader pin for segment %d: %w", segID, err)
	} else {
		_ = f.Close()
	}

	lock := flock.New(path)
	locked, err := lock.TryRLock()
	if err != nil {
		return nil, fmt.Errorf("lock reader pin for segment %d: %w", segID, err)
	}
	if !locked {
		return nil, fmt.Errorf("%w: segment %d is being reclaimed", ErrReaderPinLost, segID)
	}

	// The pin is held, but the segment could have been removed in the window
	// between opening the file and taking the lock. Verify the protected file
	// is still present before letting the reader touch its mapping.
	if _, err := os.Stat(segmentPath); err != nil {
		_ = lock.Unlock()
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: segment %d removed", ErrReaderPinLost, segID)
		}
		return nil, err
	}

	return &Pin{registry: p, segID: segID, lock: lock}, nil
}

// IsPinned reports whether any live reader currently holds a pin on the
// segment. A pin file with no lock holder is stale and is removed.
func (p *PinRegistry) IsPinned(segID SegmentID) (bool, error) {
	if _, err := os.Stat(p.dir); err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	path := p.pinPath(segID)
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}

	lock := flock.New(path)
	locked, err := lock.TryLock()
	if err != nil {
		return false, err
	}
	if !locked {
		// A reader holds the shared lock: retention must wait.
		return true, nil
	}
	// No live reader: drop the stale pin so it never blocks future cleanup.
	_ = lock.Unlock()
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return false, err
	}
	return false, nil
}

// CleanupStale removes every pin file with no live lock holder. The writer
// calls it before a retention pass so crashed readers cannot leak pins.
func (p *PinRegistry) CleanupStale() error {
	entries, err := os.ReadDir(p.dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".pin") {
			continue
		}
		path := filepath.Join(p.dir, entry.Name())
		lock := flock.New(path)
		locked, lockErr := lock.TryLock()
		if lockErr != nil {
			if os.IsNotExist(lockErr) {
				continue
			}
			return lockErr
		}
		if locked {
			_ = lock.Unlock()
			if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return nil
}

// Pin is a held cross-process segment reference.
type Pin struct {
	registry *PinRegistry
	segID    SegmentID
	lock     *flock.Flock
}

// Release frees the pin and removes its file. Safe to call more than once.
func (pn *Pin) Release() error {
	if pn == nil {
		return nil
	}
	var err error
	if pn.lock != nil {
		err = pn.lock.Unlock()
	}
	if removeErr := os.Remove(pn.registry.pinPath(pn.segID)); removeErr != nil &&
		!os.IsNotExist(removeErr) && err == nil {
		err = removeErr
	}
	return err
}
