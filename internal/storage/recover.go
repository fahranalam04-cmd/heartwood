package storage

import (
	"encoding/binary"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/fahranalam04-cmd/heartwood/internal/record"
)

// Open opens the log in dir, creating it (starting at offset 0) if the directory
// holds no segment. It runs recovery (DESIGN.md 4.3):
//
//   - Sealed segments are trusted, because a segment is synced before its
//     successor is created. Their index files are loaded, or rebuilt by a scan if
//     missing or inconsistent. Corruption found by such a scan is an error, not
//     something to truncate away: it is damage to data that was durable.
//   - The active (last) segment is scanned from its start unless the previous
//     shutdown was clean. Each batch must be well formed, in offset order and pass
//     its CRC-32C. The file is cut at the first batch that is not, which removes a
//     torn or never-completed tail and nothing else.
//     The two header fields outside the checksum are checked too: the base offset
//     against the running offset and the leader epoch against the epoch table.
//   - The epoch table is cut back to the recovered log end.
func Open(fs FS, dir string, cfg Config) (*Log, error) {
	l := &Log{fs: fs, dir: dir, cfg: cfg}
	if err := fs.MkdirAll(dir); err != nil {
		return nil, err
	}
	names, err := fs.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, n := range names {
		if n == truncateMarker {
			// A truncation was cut short by a crash: finish it, then start over.
			if err := finishTruncation(fs, dir, names); err != nil {
				return nil, err
			}
			return Open(fs, dir, cfg)
		}
	}
	clean := false
	var bases []int64
	have := map[string]bool{}
	for _, n := range names {
		have[n] = true
		switch {
		case n == cleanMarker:
			clean = true
		case strings.HasSuffix(n, logSuffix):
			if b, err := strconv.ParseInt(strings.TrimSuffix(n, logSuffix), 10, 64); err == nil && len(n) == segNameWidth+len(logSuffix) {
				bases = append(bases, b)
			}
		}
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	// Leftovers of an interrupted atomic write or segment removal.
	for _, n := range names {
		orphanIndex := (strings.HasSuffix(n, indexSuffix) || strings.HasSuffix(n, timeSuffix)) &&
			!have[n[:strings.LastIndexByte(n, '.')]+logSuffix]
		if strings.HasSuffix(n, ".tmp") || strings.HasSuffix(n, cleanedSuffix) || orphanIndex {
			if err := fs.Remove(l.path(n)); err != nil {
				return nil, err
			}
		}
	}
	if clean {
		// The marker describes the state as of the last Close. Remove it before
		// anything is written, so a crash from here on is treated as unclean.
		if err := fs.Remove(l.path(cleanMarker)); err != nil {
			return nil, err
		}
		if err := fs.SyncDir(dir); err != nil {
			return nil, err
		}
	}
	l.Recovered.Clean = clean
	// The epoch table is read first: the scan checks each batch's epoch against it.
	// A missing or damaged table is not trusted for that; it is rebuilt afterwards.
	intact, err := l.loadEpochs()
	if err != nil {
		return nil, err
	}
	l.epochsIntact = intact || len(bases) == 0
	if len(bases) == 0 {
		// A brand-new log gets its (empty) epoch table before its first segment, so
		// that from then on a missing table always means damage, never "not written
		// yet" (the broker treats a rebuilt table with suspicion, DESIGN.md 6.7).
		if !intact {
			if err := l.writeEpochs(); err != nil {
				return nil, err
			}
		}
		s, err := l.newSegment(0)
		if err != nil {
			return nil, err
		}
		l.segs = []*segment{s}
		if err := fs.SyncDir(dir); err != nil {
			return nil, err
		}
		// A new log lives in a directory that may itself be new. Its entry in the
		// parent must be durable too, or a crash can take the whole directory,
		// synced segments included.
		if err := fs.SyncDir(parent(strings.Trim(dir, "/"))); err != nil {
			return nil, err
		}
	}
	for i, base := range bases {
		f, err := fs.Open(l.path(segName(base, logSuffix)), false)
		if err != nil {
			l.Abandon()
			return nil, err
		}
		s := &segment{base: base, file: f, next: base, maxTs: noTimestamp}
		l.segs = append(l.segs, s)
		last := i == len(bases)-1
		if err := l.recoverSegment(s, last, clean); err != nil {
			l.Abandon()
			return nil, fmt.Errorf("storage: segment %d of %s: %w", base, dir, err)
		}
	}
	l.end = l.active().next
	l.synced = l.end
	if !l.epochsIntact {
		err = l.rebuildEpochs()
		l.epochsIntact, l.Recovered.EpochsRebuilt = true, true
	} else {
		err = l.trimEpochs()
	}
	if err != nil {
		l.Abandon()
		return nil, err
	}
	return l, nil
}

func (l *Log) recoverSegment(s *segment, last, clean bool) error {
	size, err := s.file.Size()
	if err != nil {
		return err
	}
	if !last || clean {
		// Trusted segment: load the indexes and learn the tail from the last index
		// entry on. Fall back to a full scan if the index files are unusable.
		if l.loadIndexes(s, size) {
			from := int64(0)
			if n := len(s.index); n > 0 {
				from = int64(s.index[n-1].pos)
			}
			valid, err := l.scan(s, from, size, false, false)
			if err == nil && valid == size {
				return nil
			}
		}
		s.index, s.times, s.maxTs, s.next, s.size = nil, nil, noTimestamp, s.base, 0
		valid, err := l.scan(s, 0, size, !l.cfg.TestSkipCRC, true)
		if err != nil {
			return err
		}
		if valid != size && !last {
			return fmt.Errorf("%w: valid data ends at byte %d of %d", ErrCorruptSegment, valid, size)
		}
		if valid == size {
			s.indexDirty = true
			return l.writeIndexes(s)
		}
		// A "clean" active segment that does not scan clean: treat as unclean below.
		s.index, s.times, s.maxTs, s.next, s.size = nil, nil, noTimestamp, s.base, 0
	}
	valid, err := l.scan(s, 0, size, !l.cfg.TestSkipCRC, true)
	if err != nil {
		return err
	}
	l.Recovered.ScannedBytes += size
	if valid < size {
		l.Recovered.TruncatedBytes += size - valid
		if err := s.file.Truncate(valid); err != nil {
			return err
		}
	}
	s.indexDirty = true
	// Whatever survived is now the durable state of this segment.
	return s.file.Sync()
}

// loadIndexes reads a segment's index files into memory and reports whether they
// are present and internally consistent.
func (l *Log) loadIndexes(s *segment, size int64) bool {
	idx, err1 := ReadFile(l.fs, l.path(segName(s.base, indexSuffix)))
	tix, err2 := ReadFile(l.fs, l.path(segName(s.base, timeSuffix)))
	if err1 != nil || err2 != nil || idx == nil || tix == nil || len(idx)%indexEntry != 0 || len(tix)%timeEntry != 0 {
		return false
	}
	s.index, s.times = nil, nil
	for i := 0; i < len(idx); i += indexEntry {
		e := offsetIndexEntry{binary.BigEndian.Uint32(idx[i:]), binary.BigEndian.Uint32(idx[i+4:])}
		if n := len(s.index); int64(e.pos) >= size || (n > 0 && (e.rel <= s.index[n-1].rel || e.pos <= s.index[n-1].pos)) {
			return false
		}
		s.index = append(s.index, e)
	}
	for i := 0; i < len(tix); i += timeEntry {
		e := timeIndexEntry{int64(binary.BigEndian.Uint64(tix[i:])), binary.BigEndian.Uint32(tix[i+8:])}
		if n := len(s.times); n > 0 && e.ts <= s.times[n-1].ts {
			return false
		}
		s.times = append(s.times, e)
	}
	if n := len(s.times); n > 0 {
		s.maxTs, s.maxTsRel = s.times[n-1].ts, s.times[n-1].rel
	}
	if size > 0 && len(s.index) == 0 {
		return false
	}
	return true
}

// scan walks batches in s from byte position `from` up to `size` and returns the
// position where valid data ends. With reindex it rebuilds the in-memory indexes
// as it goes (from must then be 0); otherwise it only refreshes the tail state
// (next offset, max timestamp, bytes since the last index entry).
func (l *Log) scan(s *segment, from, size int64, checkCRC, reindex bool) (int64, error) {
	pos := from
	s.size = from
	expect := s.base
	if !reindex {
		s.sinceIndex = 0
		if len(s.index) > 0 {
			expect = -1 // resuming mid-segment: the first batch's offset is taken as found
		}
	}
	lastEpoch := int32(-1)
	buf := make([]byte, min(int64(scanChunk), max(size-from, 0))) // no megabyte buffer for a small segment
	bufPos, bufLen := int64(0), 0                                 // buf holds file bytes [bufPos, bufPos+bufLen)
	need := func(n int) ([]byte, bool, error) {
		if pos+int64(n) > size {
			return nil, false, nil
		}
		if pos < bufPos || pos+int64(n) > bufPos+int64(bufLen) {
			if n > len(buf) {
				buf = make([]byte, n)
			}
			bufPos = pos
			bufLen = int(min(int64(len(buf)), size-pos))
			if _, err := s.file.ReadAt(buf[:bufLen], pos); err != nil {
				return nil, false, err
			}
		}
		return buf[pos-bufPos : pos-bufPos+int64(n)], true, nil
	}
	for pos < size {
		hb, ok, err := need(record.HeaderSize)
		if err != nil {
			return 0, err
		}
		if !ok {
			break
		}
		h, err := record.ParseHeader(hb)
		if err != nil || h.Magic != 2 || h.Size() > l.cfg.MaxBatchBytes || h.LastOffsetDelta < 0 || h.RecordCount < 0 {
			break
		}
		// The base offset and the leader epoch are the two fields the batch checksum
		// does not cover, so they are checked against what the log itself knows:
		// offsets are contiguous (or merely increasing, in a compacted log), and the
		// epoch is the one the epoch table gives for that offset.
		if expect >= 0 && (h.BaseOffset < expect || (h.BaseOffset != expect && !l.cfg.Compacted)) {
			break
		}
		if checkCRC && l.epochsIntact && h.LeaderEpoch != l.EpochAt(h.BaseOffset) {
			break
		}
		if h.LeaderEpoch < lastEpoch {
			break // epochs never decrease along a log, with or without a table
		}
		lastEpoch = h.LeaderEpoch
		batch, ok, err := need(h.Size())
		if err != nil {
			return 0, err
		}
		if !ok || (checkCRC && !record.VerifyCRC(batch)) {
			break
		}
		if reindex {
			s.note(h, pos, l.cfg.IndexIntervalBytes)
		} else {
			if h.MaxTimestamp > s.maxTs {
				s.maxTs, s.maxTsRel = h.MaxTimestamp, uint32(h.LastOffset()-s.base)
			}
			s.sinceIndex += h.Size()
			s.size = pos + int64(h.Size())
			s.next = h.NextOffset()
		}
		pos += int64(h.Size())
		expect = h.NextOffset()
	}
	return pos, nil
}

// rescan rebuilds a segment's in-memory state after its file was cut to size.
func (l *Log) rescan(s *segment, size int64) error {
	s.index, s.times, s.maxTs, s.next, s.size, s.sinceIndex = nil, nil, noTimestamp, s.base, 0, 0
	valid, err := l.scan(s, 0, size, false, true)
	if err != nil {
		return err
	}
	if valid != size {
		return fmt.Errorf("storage: segment %d does not parse after truncation to %d", s.base, size)
	}
	s.indexDirty = true
	return nil
}
