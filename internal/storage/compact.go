package storage

import (
	"fmt"

	"github.com/fahranalam04-cmd/heartwood/internal/record"
)

// ScanHeaders calls fn with the header of every batch in the log, in order,
// stopping early if fn returns false. The core uses it to rebuild state that is
// derived from the log (per-producer sequence numbers) when a partition is opened.
func (l *Log) ScanHeaders(fn func(h record.Header) bool) error {
	if err := l.Flush(); err != nil {
		return err
	}
	var hdr [record.HeaderSize]byte
	for _, s := range l.segs {
		for pos := int64(0); pos < s.size; {
			if _, err := s.file.ReadAt(hdr[:], pos); err != nil {
				return err
			}
			h, err := record.ParseHeader(hdr[:])
			if err != nil {
				return fmt.Errorf("storage: bad batch header at %d in segment %d: %v", pos, s.base, err)
			}
			if !fn(h) {
				return nil
			}
			pos += int64(h.Size())
		}
	}
	return nil
}

const cleanedSuffix = ".cleaned"

// Compact rewrites the sealed segments of a compacted log, dropping every record
// keep rejects. keep is given the record's offset. Control batches and compressed
// batches are carried over untouched (the broker never decompresses, and it only
// compacts logs whose batches it wrote itself). The active segment is never
// rewritten. It returns the number of records dropped.
//
// Each segment is replaced atomically: the survivors are written to a side file
// and synced, the segment's index files are removed, and the side file is renamed
// over the segment. A crash at any point leaves either the old segment or the new
// one, and never an index that describes the other; a missing index is rebuilt.
func (l *Log) Compact(keep func(offset int64, r record.Record) bool) (dropped int, err error) {
	if l.failed != nil {
		return 0, l.failed
	}
	if !l.cfg.Compacted {
		return 0, fmt.Errorf("storage: Compact on a log that is not configured as compacted")
	}
	for _, s := range l.segs[:len(l.segs)-1] {
		if s.size == 0 {
			continue
		}
		old := make([]byte, s.size)
		if _, err := s.file.ReadAt(old, 0); err != nil {
			return dropped, err
		}
		cleaned := make([]byte, 0, len(old))
		gone := 0
		for rest := old; len(rest) > 0; {
			h, err := record.ParseHeader(rest)
			if err != nil || h.Size() > len(rest) {
				return dropped, fmt.Errorf("storage: segment %d does not parse during compaction: %v", s.base, err)
			}
			batch := rest[:h.Size()]
			rest = rest[h.Size():]
			if h.IsControl() || h.Codec() != 0 {
				cleaned = append(cleaned, batch...)
				continue
			}
			kept, err := record.Filter(batch, func(r record.Record) bool {
				if keep(h.BaseOffset+int64(r.OffsetDelta), r) {
					return true
				}
				gone++
				return false
			})
			if err != nil {
				return dropped, err
			}
			cleaned = append(cleaned, kept...)
		}
		if gone == 0 {
			continue
		}
		if err := l.replaceSegment(s, cleaned); err != nil {
			return dropped, l.fail(err)
		}
		dropped += gone
	}
	return dropped, nil
}

// replaceSegment swaps a sealed segment's contents for data.
func (l *Log) replaceSegment(s *segment, data []byte) error {
	name := segName(s.base, logSuffix)
	side, err := l.fs.Open(l.path(name+cleanedSuffix), true)
	if err != nil {
		return err
	}
	if err = side.Truncate(0); err == nil {
		_, err = side.WriteAt(data, 0)
	}
	if err == nil {
		err = side.Sync()
	}
	if cerr := side.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	// Indexes first: once they are gone, no crash can pair an old index with the
	// new segment.
	for _, suffix := range []string{indexSuffix, timeSuffix} {
		if err := l.fs.Remove(l.path(segName(s.base, suffix))); err != nil {
			return err
		}
	}
	if err := l.fs.SyncDir(l.dir); err != nil {
		return err
	}
	if err := s.file.Close(); err != nil {
		return err
	}
	if err := l.fs.Rename(l.path(name+cleanedSuffix), l.path(name)); err != nil {
		return err
	}
	if err := l.fs.SyncDir(l.dir); err != nil {
		return err
	}
	if s.file, err = l.fs.Open(l.path(name), false); err != nil {
		return err
	}
	// A segment compacted down to nothing still marks where its offsets ended.
	next := s.next
	if err := l.rescan(s, int64(len(data))); err != nil {
		return err
	}
	s.next = max(s.next, next)
	return l.writeIndexes(s)
}
