package walfs

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

// An unsealed segment keeps a fixed-size tail descriptor in the space reserved
// for sealing. It records the valid end, record count and a short window of
// record checksums. Recovery can validate the descriptor and the records it
// names without walking the whole segment. If any of that fails, recovery
// falls back to the normal full scan.
//
// The descriptor is updated in the mmap with every append, alongside the
// segment header. It adds no flush or fsync to the write path.
//
// Layout (little endian):
//
//	0..3   magic
//	4..5   version
//	6..7   ring entry count
//	8..15  valid end offset
//	16..23 record count
//	24..27 offset of last record
//	28..31 payload length of last record
//	32..35 stored CRC of last record
//	36..39 CRC of the head and ring entries
//	40..   ring entries, each {offset u32, length u32, crc u32}
//
// The ring is the newest min(count, capacity) records, in append order. The
// last entry always matches the summary in the head. A small segment may have
// no ring entries; the head still validates the last record.

const (
	tailDescriptorHeadSize  = 40
	tailDescriptorMaxSize   = 512
	tailDescriptorEntrySize = 12
	tailDescriptorMagic     = 0x57414C54 // "WALT"
	tailDescriptorVersion   = 1
)

type tailRecordSummary struct {
	Offset int64
	Length uint32
	CRC    uint32
}

func tailDescriptorSizeFor(segSize int64) int64 {
	return min(tailDescriptorMaxSize, maxFooterSize(segSize))
}

func tailDescriptorCapacityFor(segSize int64) int {
	size := tailDescriptorSizeFor(segSize)
	if size < tailDescriptorHeadSize {
		return 0
	}
	return int((size - tailDescriptorHeadSize) / tailDescriptorEntrySize)
}

// tailDescriptorOffset is in the space reserved for the seal footer. Records
// may end at this offset, but never write into it.
func (seg *Segment) tailDescriptorOffset() int64 {
	return seg.recordLimit()
}

func (seg *Segment) rememberTailRecordLocked(offset int64, length uint32, storedCRC uint32) {
	summary := tailRecordSummary{Offset: offset, Length: length, CRC: storedCRC}
	seg.tailLast = summary
	seg.tailHasLast = true

	capacity := tailDescriptorCapacityFor(seg.mmapSize)
	if capacity == 0 {
		deleteTailSummaries(seg)
		return
	}
	if len(seg.tailEntries) == capacity {
		copy(seg.tailEntries, seg.tailEntries[1:])
		seg.tailEntries[capacity-1] = summary
		return
	}
	seg.tailEntries = append(seg.tailEntries, summary)
}

func (seg *Segment) rememberTailRecordAtLocked(offset int64, length uint32) {
	seg.rememberTailRecordLocked(offset, length, seg.recordCRC(offset))
}

func (seg *Segment) recordCRC(offset int64) uint32 {
	return binary.LittleEndian.Uint32(seg.mmapData[offset : offset+4])
}

func (seg *Segment) resetTailSummariesFromEntriesLocked(entries []segmentIndexEntry, count uint64) {
	deleteTailSummaries(seg)
	if count == 0 {
		return
	}
	capacity := tailDescriptorCapacityFor(seg.mmapSize)
	start := 0
	if capacity == 0 {
		start = len(entries) - 1
	} else if len(entries) > capacity {
		start = len(entries) - capacity
	}
	for _, entry := range entries[start:] {
		seg.rememberTailRecordAtLocked(int64(entry.Offset), entry.Length)
	}
}

func deleteTailSummaries(seg *Segment) {
	seg.tailEntries = nil
	seg.tailLast = tailRecordSummary{}
	seg.tailHasLast = false
}

func (seg *Segment) clearTailDescriptorLocked() {
	offset := seg.tailDescriptorOffset()
	size := tailDescriptorSizeFor(seg.mmapSize)
	if offset >= 0 && offset+size <= seg.mmapSize {
		clear(seg.mmapData[offset : offset+size])
	}
}

// writeTailDescriptorLocked writes the current tail summary. The caller must
// hold writeMu. It never flushes; normal flush/sync boundaries persist it with
// the records and header.
func (seg *Segment) writeTailDescriptorLocked() {
	offset := seg.tailDescriptorOffset()
	size := tailDescriptorSizeFor(seg.mmapSize)
	if offset+tailDescriptorHeadSize > seg.mmapSize || offset+size > seg.mmapSize {
		return
	}

	end := seg.writeOffset.Load()
	if end > offset {
		// The file was shortened below the original record limit. Its old
		// records may extend into the reserve, so do not overwrite them.
		return
	}
	count := seg.indexedCount()
	head := seg.mmapData[offset : offset+tailDescriptorHeadSize]

	binary.LittleEndian.PutUint32(head[0:4], tailDescriptorMagic)
	binary.LittleEndian.PutUint16(head[4:6], tailDescriptorVersion)
	ringCount := len(seg.tailEntries)
	binary.LittleEndian.PutUint16(head[6:8], uint16(ringCount))
	binary.LittleEndian.PutUint64(head[8:16], uint64(end))
	binary.LittleEndian.PutUint64(head[16:24], count)

	var last tailRecordSummary
	if count > 0 && seg.tailHasLast {
		last = seg.tailLast
	}
	binary.LittleEndian.PutUint32(head[24:28], uint32(last.Offset))
	binary.LittleEndian.PutUint32(head[28:32], last.Length)
	binary.LittleEndian.PutUint32(head[32:36], last.CRC)

	entries := seg.mmapData[offset+tailDescriptorHeadSize : offset+tailDescriptorHeadSize+int64(ringCount*tailDescriptorEntrySize)]
	for i, summary := range seg.tailEntries {
		entry := entries[i*tailDescriptorEntrySize:]
		binary.LittleEndian.PutUint32(entry[0:4], uint32(summary.Offset))
		binary.LittleEndian.PutUint32(entry[4:8], summary.Length)
		binary.LittleEndian.PutUint32(entry[8:12], summary.CRC)
	}

	checksum := crc32.Checksum(head[0:36], crcTable)
	checksum = crc32.Update(checksum, crcTable, entries)
	binary.LittleEndian.PutUint32(head[36:40], checksum)
}

// loadTailDescriptorLocked validates a candidate tail and adopts it as the
// recovery result. It never scans records outside the descriptor's window.
func (seg *Segment) loadTailDescriptorLocked(meta *SegmentHeader) (int64, uint64, error) {
	offset := seg.tailDescriptorOffset()
	if offset < segmentHeaderSize || offset+tailDescriptorSizeFor(seg.mmapSize) > seg.mmapSize {
		return 0, 0, fmt.Errorf("tail descriptor does not fit")
	}
	// A footer written just before a crash means an interrupted seal. Its
	// sentinel is deliberately invalid as a record length, so use the scan.
	if meta.WriteOffset >= segmentHeaderSize && meta.WriteOffset+8 <= seg.mmapSize {
		if binary.LittleEndian.Uint32(seg.mmapData[meta.WriteOffset:]) == footerMagic &&
			binary.LittleEndian.Uint32(seg.mmapData[meta.WriteOffset+4:]) == footerLenSentinel {
			return 0, 0, fmt.Errorf("segment carries an uncommitted footer")
		}
	}

	head := seg.mmapData[offset : offset+tailDescriptorHeadSize]
	if binary.LittleEndian.Uint32(head[0:4]) != tailDescriptorMagic ||
		binary.LittleEndian.Uint16(head[4:6]) != tailDescriptorVersion {
		return 0, 0, fmt.Errorf("tail descriptor missing")
	}
	ringCount := int(binary.LittleEndian.Uint16(head[6:8]))
	capacity := tailDescriptorCapacityFor(seg.mmapSize)
	if ringCount > capacity {
		return 0, 0, fmt.Errorf("tail ring has %d entries, capacity %d", ringCount, capacity)
	}
	entriesEnd := offset + tailDescriptorHeadSize + int64(ringCount*tailDescriptorEntrySize)
	if entriesEnd > offset+tailDescriptorSizeFor(seg.mmapSize) {
		return 0, 0, fmt.Errorf("tail ring does not fit")
	}
	entries := seg.mmapData[offset+tailDescriptorHeadSize : entriesEnd]
	checksum := crc32.Checksum(head[0:36], crcTable)
	checksum = crc32.Update(checksum, crcTable, entries)
	if binary.LittleEndian.Uint32(head[36:40]) != checksum {
		return 0, 0, fmt.Errorf("tail descriptor checksum mismatch")
	}

	end := int64(binary.LittleEndian.Uint64(head[8:16]))
	count := binary.LittleEndian.Uint64(head[16:24])
	if end != meta.WriteOffset || count != uint64(meta.EntryCount) {
		return 0, 0, fmt.Errorf("tail descriptor end/count %d/%d, header says %d/%d", end, count, meta.WriteOffset, meta.EntryCount)
	}
	if end < segmentHeaderSize || end > offset {
		return 0, 0, fmt.Errorf("tail end %d outside records area", end)
	}
	if count == 0 {
		if end != segmentHeaderSize || ringCount != 0 {
			return 0, 0, fmt.Errorf("empty segment has a non-empty tail")
		}
		return end, count, nil
	}
	if count > uint64((end-segmentHeaderSize)/recordOverhead(0)) {
		return 0, 0, fmt.Errorf("tail count %d cannot fit before %d", count, end)
	}
	expectedRing := min(int(count), capacity)
	if ringCount != expectedRing {
		return 0, 0, fmt.Errorf("tail ring has %d entries, want %d", ringCount, expectedRing)
	}

	last := tailRecordSummary{
		Offset: int64(binary.LittleEndian.Uint32(head[24:28])),
		Length: binary.LittleEndian.Uint32(head[28:32]),
		CRC:    binary.LittleEndian.Uint32(head[32:36]),
	}
	var summaries []tailRecordSummary
	if ringCount > 0 {
		summaries = make([]tailRecordSummary, ringCount)
		for i := range summaries {
			entry := entries[i*tailDescriptorEntrySize:]
			summaries[i] = tailRecordSummary{
				Offset: int64(binary.LittleEndian.Uint32(entry[0:4])),
				Length: binary.LittleEndian.Uint32(entry[4:8]),
				CRC:    binary.LittleEndian.Uint32(entry[8:12]),
			}
		}
		last = summaries[len(summaries)-1]
	}

	var expectedOffset int64 = -1
	for _, summary := range summaries {
		if err := seg.validateTailRecord(summary, end); err != nil {
			return 0, 0, err
		}
		if expectedOffset >= 0 && summary.Offset != expectedOffset {
			return 0, 0, fmt.Errorf("tail records are not contiguous at %d, want %d", summary.Offset, expectedOffset)
		}
		expectedOffset = summary.Offset + recordOverhead(int64(summary.Length))
	}
	if err := seg.validateTailRecord(last, end); err != nil {
		return 0, 0, err
	}
	if last.Offset+recordOverhead(int64(last.Length)) != end {
		return 0, 0, fmt.Errorf("last tail record ends at %d, want %d", last.Offset+recordOverhead(int64(last.Length)), end)
	}

	seg.tailEntries = summaries
	seg.tailLast = last
	seg.tailHasLast = true
	return end, count, nil
}

func (seg *Segment) validateTailRecord(summary tailRecordSummary, end int64) error {
	if summary.Offset < segmentHeaderSize || summary.Offset%alignSize != 0 ||
		summary.Offset+recordHeaderSize > end {
		return fmt.Errorf("tail record offset %d is invalid", summary.Offset)
	}
	if summary.Offset+recordOverhead(int64(summary.Length)) > end {
		return fmt.Errorf("tail record at %d ends past %d", summary.Offset, end)
	}
	header := seg.mmapData[summary.Offset : summary.Offset+recordHeaderSize]
	if binary.LittleEndian.Uint32(header[4:8]) != summary.Length {
		return fmt.Errorf("tail record at %d has length %d, want %d", summary.Offset, binary.LittleEndian.Uint32(header[4:8]), summary.Length)
	}
	if binary.LittleEndian.Uint32(header[0:4]) != summary.CRC {
		return fmt.Errorf("tail record at %d CRC %08x, want %08x", summary.Offset, binary.LittleEndian.Uint32(header[0:4]), summary.CRC)
	}
	data := seg.mmapData[summary.Offset+recordHeaderSize : summary.Offset+recordHeaderSize+int64(summary.Length)]
	if crc32Checksum(header[4:], data) != summary.CRC {
		return fmt.Errorf("tail record at %d checksum mismatch", summary.Offset)
	}
	trailerOffset := summary.Offset + recordHeaderSize + int64(summary.Length)
	trailer := seg.mmapData[trailerOffset : trailerOffset+recordTrailerMarkerSize]
	if !bytes.Equal(trailer, trailerMarker) {
		return fmt.Errorf("tail record at %d has an invalid trailer", summary.Offset)
	}
	return nil
}
