package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/fahranalam04-cmd/heartwood/internal/record"
)

// Config holds a log's tunables. The zero value is not usable; start from
// DefaultConfig.
type Config struct {
	SegmentBytes       int64 // roll to a new segment before the active one would exceed this
	IndexIntervalBytes int   // add an index entry after this many bytes of batches
	RetentionBytes     int64 // delete old segments while the log is larger than this; -1 = no limit
	RetentionMs        int64 // delete segments whose newest record is older than this; -1 = no limit
	MaxBatchBytes      int   // recovery treats a larger length field as garbage
	Compacted          bool  // offsets may have gaps (a compacted log, M2); otherwise they are contiguous

	// TestSkipCRC disables checksum validation during recovery. It exists only as
	// the planted bug that shows the recovery test can fail (COMMON rule: every
	// checker needs a negative control). Nothing outside tests sets it.
	TestSkipCRC bool
}

// DefaultConfig returns the defaults: 256 MiB segments (Kafka uses 1 GiB; a smaller
// active segment bounds the recovery scan after a crash), an index entry every
// 4 KiB, seven days of retention by time and none by size.
func DefaultConfig() Config {
	return Config{
		SegmentBytes:       256 << 20,
		IndexIntervalBytes: 4096,
		RetentionBytes:     -1,
		RetentionMs:        7 * 24 * 3600 * 1000,
		MaxBatchBytes:      64 << 20,
	}
}

// Errors returned by Log methods.
var (
	ErrOutOfRange     = errors.New("storage: offset out of range")
	ErrCorruptSegment = errors.New("storage: corruption in a sealed segment")
	ErrNotBoundary    = errors.New("storage: offset is not a batch boundary")
	ErrEpoch          = errors.New("storage: epoch must increase")
	ErrFailed         = errors.New("storage: log has failed and is closed to writes")
)

// EpochEntry says that leader epoch Epoch begins at offset Start. The epoch table
// is the list of these, increasing in both fields. An entry may be zero-width (the
// next entry has the same Start): that is how a leader that appended nothing in
// its term is still recorded, which Raft needs (DESIGN.md 6.1).
type EpochEntry struct {
	Epoch int32
	Start int64
}

const (
	logSuffix      = ".log"
	indexSuffix    = ".index"
	timeSuffix     = ".timeindex"
	epochsFile     = "epochs"
	cleanMarker    = "clean-shutdown"
	truncateMarker = "truncating"
	indexEntry     = 8  // relative offset u32, position u32
	timeEntry      = 12 // timestamp i64, relative offset u32
	scanChunk      = 1 << 20
	noTimestamp    = int64(-1)
	segNameWidth   = 20
)

type offsetIndexEntry struct {
	rel uint32 // last offset of a batch, relative to the segment base
	pos uint32 // byte position at which that batch starts
}

type timeIndexEntry struct {
	ts  int64  // largest timestamp in the segment up to and including this batch
	rel uint32 // last offset (relative) of the batch holding that timestamp
}

// segment is one <base>.log file with its two sparse indexes.
type segment struct {
	base       int64
	file       File
	size       int64 // bytes of valid batches
	next       int64 // offset after the last batch (== base when empty)
	index      []offsetIndexEntry
	times      []timeIndexEntry
	maxTs      int64 // largest batch MaxTimestamp, noTimestamp when empty
	maxTsRel   uint32
	sinceIndex int // bytes appended since the last index entry
	indexDirty bool
}

// Log is a partition's log: a sequence of segments, the last of which is active.
// It is not safe for concurrent use; the core is single-threaded.
type Log struct {
	fs     FS
	dir    string
	cfg    Config
	segs   []*segment
	epochs []EpochEntry
	pend   []byte // appended but not yet written to the active segment (Flush)
	pendAt int64  // the file position pend belongs at
	end    int64  // log end offset: the offset the next batch will get
	synced int64  // every offset below this is synced to disk
	failed error
	// epochsIntact is false while Open works without a trustworthy epoch table.
	epochsIntact bool
	// Recovered describes what Open had to do; the broker logs it.
	Recovered RecoveryInfo
}

// RecoveryInfo reports what Open found.
type RecoveryInfo struct {
	Clean          bool  // the previous shutdown was clean; no scan was needed
	TruncatedBytes int64 // bytes cut from the active segment's tail
	ScannedBytes   int64
	EpochsRebuilt  bool // the epoch table was missing or damaged and was rebuilt from the batches
}

func segName(base int64, suffix string) string {
	s := strconv.FormatInt(base, 10)
	return strings.Repeat("0", segNameWidth-len(s)) + s + suffix
}

func (l *Log) path(name string) string { return l.dir + "/" + name }

// Start is the log start offset: the first offset still present.
func (l *Log) Start() int64 { return l.segs[0].base }

// End is the log end offset: one past the last offset written.
func (l *Log) End() int64 { return l.end }

// Synced is the offset below which everything has been synced to disk.
func (l *Log) Synced() int64 { return l.synced }

// Size is the total bytes of batches held.
func (l *Log) Size() int64 {
	var n int64
	for _, s := range l.segs {
		n += s.size
	}
	return n
}

// Segments is the number of segment files.
func (l *Log) Segments() int { return len(l.segs) }

func (l *Log) active() *segment { return l.segs[len(l.segs)-1] }

func (l *Log) fail(err error) error {
	if l.failed == nil {
		l.failed = fmt.Errorf("%w: %v", ErrFailed, err)
	}
	return l.failed
}

// ---------------------------------------------------------------- append

// Append writes one validated batch at the log end, stamping it with the next
// offset and the current leader epoch (both outside the batch checksum). It returns
// the first and last offsets assigned. The batch is not durable until Sync.
//
// An epoch must have been started: every batch in the log carries the epoch the
// epoch table gives for its offset (invariant I7), which is what lets recovery
// cross-check the one header field no checksum covers.
func (l *Log) Append(batch []byte) (base, last int64, err error) {
	h, err := record.ParseHeader(batch)
	if err != nil || h.Size() != len(batch) {
		return 0, 0, fmt.Errorf("storage: append of a malformed batch: %v", err)
	}
	if len(l.epochs) == 0 {
		return 0, 0, fmt.Errorf("%w: append before any epoch was started", ErrEpoch)
	}
	record.SetBaseOffset(batch, l.end)
	record.SetLeaderEpoch(batch, l.LastEpoch())
	h.BaseOffset = l.end
	if err := l.appendBatch(batch, h); err != nil {
		return 0, 0, err
	}
	return h.BaseOffset, h.LastOffset(), nil
}

// AppendAt writes a batch whose offset and epoch were assigned elsewhere (a
// follower replicating its leader's log, M3). The batch must start exactly at the
// log end and carry the log's current epoch; the caller starts a new epoch first
// when the leader's epoch has moved on.
func (l *Log) AppendAt(batch []byte) error {
	h, err := record.ParseHeader(batch)
	if err != nil || h.Size() != len(batch) {
		return fmt.Errorf("storage: append of a malformed batch: %v", err)
	}
	if h.BaseOffset != l.end {
		return fmt.Errorf("%w: batch starts at %d, log ends at %d", ErrOutOfRange, h.BaseOffset, l.end)
	}
	if len(l.epochs) == 0 || h.LeaderEpoch != l.LastEpoch() {
		return fmt.Errorf("%w: batch has epoch %d, log is in epoch %d", ErrEpoch, h.LeaderEpoch, l.LastEpoch())
	}
	return l.appendBatch(batch, h)
}

func (l *Log) appendBatch(batch []byte, h record.Header) error {
	if l.failed != nil {
		return l.failed
	}
	if a := l.active(); a.size > 0 && a.size+int64(len(batch)) > l.cfg.SegmentBytes {
		if err := l.roll(); err != nil {
			return l.fail(err)
		}
	}
	a := l.active()
	// Experiment B of milestone 4: collect the appends of one batch of events and
	// write them with one call (Flush), instead of one write per record batch.
	if len(l.pend) == 0 {
		l.pendAt = a.size
	}
	l.pend = append(l.pend, batch...)
	a.note(h, a.size, l.cfg.IndexIntervalBytes)
	l.end = h.NextOffset()
	return nil
}

// Flush writes what Append has collected. Everything that reads the active
// segment or changes its shape flushes first.
func (l *Log) Flush() error {
	if len(l.pend) == 0 {
		return nil
	}
	if l.failed != nil {
		return l.failed
	}
	_, err := l.active().file.WriteAt(l.pend, l.pendAt)
	l.pend = l.pend[:0]
	if err != nil {
		return l.fail(err)
	}
	return nil
}

// note updates a segment's in-memory state for a batch at byte position pos.
func (s *segment) note(h record.Header, pos int64, interval int) {
	// Kafka's convention, which kafka-dump-log checks: an index entry carries the
	// batch's last offset and the position where the batch starts.
	rel := uint32(h.LastOffset() - s.base)
	if h.MaxTimestamp > s.maxTs {
		s.maxTs, s.maxTsRel = h.MaxTimestamp, rel
	}
	if len(s.index) == 0 || s.sinceIndex >= interval {
		s.index = append(s.index, offsetIndexEntry{rel, uint32(pos)})
		if len(s.times) == 0 || s.maxTs > s.times[len(s.times)-1].ts {
			s.times = append(s.times, timeIndexEntry{s.maxTs, s.maxTsRel})
		}
		s.sinceIndex = 0
		s.indexDirty = true
	}
	s.sinceIndex += h.Size()
	s.size = pos + int64(h.Size())
	s.next = h.NextOffset()
}

// roll seals the active segment (syncing it and writing its indexes) and starts a
// new one at the log end. Invariant I3: only the last segment can hold unsynced bytes.
func (l *Log) roll() error {
	if err := l.Flush(); err != nil {
		return err
	}
	if err := l.sealActive(); err != nil {
		return err
	}
	s, err := l.newSegment(l.end)
	if err != nil {
		return err
	}
	l.segs = append(l.segs, s)
	return l.fs.SyncDir(l.dir)
}

func (l *Log) newSegment(base int64) (*segment, error) {
	f, err := l.fs.Open(l.path(segName(base, logSuffix)), true)
	if err != nil {
		return nil, err
	}
	if err := f.Truncate(0); err != nil {
		f.Close()
		return nil, err
	}
	return &segment{base: base, file: f, next: base, maxTs: noTimestamp}, nil
}

func (l *Log) sealActive() error {
	if err := l.Flush(); err != nil {
		return err
	}
	a := l.active()
	if err := a.file.Sync(); err != nil {
		return err
	}
	l.synced = l.end
	return l.writeIndexes(a)
}

// writeIndexes stores a segment's index files in Kafka's own formats, so that
// Kafka's kafka-dump-log can check them.
func (l *Log) writeIndexes(s *segment) error {
	if !s.indexDirty {
		return nil
	}
	idx := make([]byte, 0, len(s.index)*indexEntry)
	for _, e := range s.index {
		idx = binary.BigEndian.AppendUint32(idx, e.rel)
		idx = binary.BigEndian.AppendUint32(idx, e.pos)
	}
	tix := make([]byte, 0, len(s.times)*timeEntry)
	for _, e := range s.times {
		tix = binary.BigEndian.AppendUint64(tix, uint64(e.ts))
		tix = binary.BigEndian.AppendUint32(tix, e.rel)
	}
	for _, w := range []struct {
		suffix string
		data   []byte
	}{{indexSuffix, idx}, {timeSuffix, tix}} {
		f, err := l.fs.Open(l.path(segName(s.base, w.suffix)), true)
		if err != nil {
			return err
		}
		if err = f.Truncate(0); err == nil {
			_, err = f.WriteAt(w.data, 0)
		}
		if err == nil {
			err = f.Sync()
		}
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
	}
	s.indexDirty = false
	return nil
}

// Sync makes every batch appended so far durable. One call covers any number of
// appends: this is the group commit point (DESIGN.md 2.4).
func (l *Log) Sync() error {
	if l.failed != nil {
		return l.failed
	}
	if err := l.Flush(); err != nil {
		return err
	}
	if l.synced == l.end {
		return nil
	}
	if err := l.active().file.Sync(); err != nil {
		return l.fail(err)
	}
	l.synced = l.end
	return nil
}

// ---------------------------------------------------------------- read

// segmentFor returns the index of the segment that holds offset, or would.
func (l *Log) segmentFor(offset int64) int {
	i := sort.Search(len(l.segs), func(i int) bool { return l.segs[i].base > offset }) - 1
	return max(i, 0)
}

// seek returns the byte position of the first batch in s whose last offset is at
// or after offset (s.size if there is none). The sparse index gives the start of a
// batch that ends at or before offset; batch headers are walked from there.
func (l *Log) seek(s *segment, offset int64) (int64, error) {
	pos := int64(0)
	if offset > s.base {
		rel := uint32(min(offset-s.base, int64(^uint32(0))))
		i := sort.Search(len(s.index), func(i int) bool { return s.index[i].rel > rel }) - 1
		if i >= 0 {
			pos = int64(s.index[i].pos)
		}
	}
	var hdr [record.HeaderSize]byte
	for pos < s.size {
		if _, err := s.file.ReadAt(hdr[:], pos); err != nil {
			return 0, err
		}
		h, err := record.ParseHeader(hdr[:])
		if err != nil {
			return 0, fmt.Errorf("storage: bad batch header at %d in segment %d: %v", pos, s.base, err)
		}
		if h.LastOffset() >= offset {
			return pos, nil
		}
		pos += int64(h.Size())
	}
	return s.size, nil
}

// Read returns whole batches starting with the one that contains offset, up to
// about maxBytes and never including a batch that reaches upTo or beyond (callers
// pass the high watermark). At least one batch is returned if one is available,
// even if it is larger than maxBytes, so a consumer can always make progress. A
// nil result means there is nothing to read below upTo.
func (l *Log) Read(offset int64, maxBytes int, upTo int64) ([]byte, error) {
	if err := l.Flush(); err != nil {
		return nil, err
	}
	if offset < l.Start() || offset > l.end {
		return nil, ErrOutOfRange
	}
	upTo = min(upTo, l.end)
	if offset >= upTo {
		return nil, nil
	}
	for i := l.segmentFor(offset); i < len(l.segs); i++ {
		s := l.segs[i]
		if offset >= s.next {
			continue // offset is at this segment's end: the data is in the next one
		}
		pos, err := l.seek(s, offset)
		if err != nil {
			return nil, err
		}
		if pos >= s.size {
			continue // a compacted segment may hold nothing at or after offset
		}
		want := int64(max(maxBytes, record.HeaderSize))
		buf := make([]byte, min(want, s.size-pos))
		if _, err := s.file.ReadAt(buf, pos); err != nil {
			return nil, err
		}
		// Keep whole batches that end below upTo.
		n := 0
		for n+record.HeaderSize <= len(buf) {
			h, err := record.ParseHeader(buf[n:])
			if err != nil {
				return nil, fmt.Errorf("storage: bad batch header at %d in segment %d: %v", pos+int64(n), s.base, err)
			}
			if h.LastOffset() >= upTo {
				break
			}
			if n+h.Size() > len(buf) {
				if n == 0 {
					// The first batch alone exceeds maxBytes: return it whole.
					whole := make([]byte, h.Size())
					if _, err := s.file.ReadAt(whole, pos); err != nil {
						return nil, err
					}
					return whole, nil
				}
				break
			}
			n += h.Size()
		}
		if n == 0 {
			return nil, nil
		}
		return buf[:n], nil
	}
	return nil, nil
}

// OffsetForTimestamp finds the first record below upTo whose timestamp is at or
// after ts, returning its offset and timestamp. For an uncompressed batch the
// answer is exact. For a compressed batch the broker does not look inside, and
// answers with the batch's first offset and base timestamp (DESIGN.md 4.5).
func (l *Log) OffsetForTimestamp(ts int64, upTo int64) (offset, timestamp int64, found bool, err error) {
	if err := l.Flush(); err != nil {
		return 0, 0, false, err
	}
	upTo = min(upTo, l.end)
	for _, s := range l.segs {
		if s.maxTs < ts || s.size == 0 {
			continue
		}
		// Every batch before the last index entry with a smaller max timestamp is
		// too old; start the walk there.
		start := s.base
		i := sort.Search(len(s.times), func(i int) bool { return s.times[i].ts >= ts }) - 1
		if i >= 0 {
			start = s.base + int64(s.times[i].rel)
		}
		pos, err := l.seek(s, start)
		if err != nil {
			return 0, 0, false, err
		}
		var hdr [record.HeaderSize]byte
		for pos < s.size {
			if _, err := s.file.ReadAt(hdr[:], pos); err != nil {
				return 0, 0, false, err
			}
			h, err := record.ParseHeader(hdr[:])
			if err != nil {
				return 0, 0, false, err
			}
			if h.BaseOffset >= upTo {
				return 0, 0, false, nil
			}
			if h.MaxTimestamp >= ts {
				if h.Codec() != 0 {
					return h.BaseOffset, h.BaseTimestamp, true, nil
				}
				batch := make([]byte, h.Size())
				if _, err := s.file.ReadAt(batch, pos); err != nil {
					return 0, 0, false, err
				}
				err = record.EachRecord(batch, func(r record.Record) bool {
					if t := h.BaseTimestamp + r.TimestampDelta; t >= ts {
						offset, timestamp, found = h.BaseOffset+int64(r.OffsetDelta), t, true
						return false
					}
					return true
				})
				if err != nil {
					return 0, 0, false, err
				}
				if found {
					return offset, timestamp, offset < upTo, nil
				}
			}
			pos += int64(h.Size())
		}
	}
	return 0, 0, false, nil
}

// MaxTimestamp returns the largest record timestamp in the log and the offset of
// the first record that carries it; found is false for an empty log. For a
// compressed batch the broker does not look inside and answers with the batch's
// last offset (DESIGN.md 4.5).
func (l *Log) MaxTimestamp() (timestamp, offset int64, found bool, err error) {
	if err := l.Flush(); err != nil {
		return 0, 0, false, err
	}
	timestamp = noTimestamp
	var in *segment
	for _, s := range l.segs {
		if s.size > 0 && s.maxTs > timestamp {
			timestamp, in, found = s.maxTs, s, true
		}
	}
	if !found {
		return noTimestamp, -1, false, nil
	}
	pos, err := l.seek(in, in.base+int64(in.maxTsRel))
	if err != nil {
		return 0, 0, false, err
	}
	var hdr [record.HeaderSize]byte
	if _, err := in.file.ReadAt(hdr[:], pos); err != nil {
		return 0, 0, false, err
	}
	h, err := record.ParseHeader(hdr[:])
	if err != nil {
		return 0, 0, false, err
	}
	if h.Codec() != 0 {
		return timestamp, h.LastOffset(), true, nil
	}
	batch := make([]byte, h.Size())
	if _, err := in.file.ReadAt(batch, pos); err != nil {
		return 0, 0, false, err
	}
	offset = h.LastOffset()
	err = record.EachRecord(batch, func(r record.Record) bool {
		if h.BaseTimestamp+r.TimestampDelta == timestamp {
			offset = h.BaseOffset + int64(r.OffsetDelta)
			return false
		}
		return true
	})
	return timestamp, offset, true, err
}

// ---------------------------------------------------------------- epochs

// Epochs returns a copy of the epoch table.
func (l *Log) Epochs() []EpochEntry { return append([]EpochEntry(nil), l.epochs...) }

// LastEpoch is the newest epoch in the table, or -1 if the table is empty.
func (l *Log) LastEpoch() int32 {
	if len(l.epochs) == 0 {
		return -1
	}
	return l.epochs[len(l.epochs)-1].Epoch
}

// StartEpoch records that a new leader epoch begins at the current log end and
// makes that durable. The log is synced first, so the entry never points past what
// is on disk: a crash must not be able to take away offsets below a recorded epoch
// start, because the entry is itself a (zero-width) Raft entry that the node may
// have acknowledged (DESIGN.md 6.2, 6.7).
func (l *Log) StartEpoch(epoch int32) error {
	if l.failed != nil {
		return l.failed
	}
	if epoch <= l.LastEpoch() {
		return fmt.Errorf("%w: %d after %d", ErrEpoch, epoch, l.LastEpoch())
	}
	if err := l.Sync(); err != nil {
		return err
	}
	l.epochs = append(l.epochs, EpochEntry{epoch, l.end})
	if err := l.writeEpochs(); err != nil {
		return l.fail(err)
	}
	return nil
}

// EpochAt returns the epoch under which offset was (or would be) written: the last
// table entry starting at or before it; -1 if there is none.
func (l *Log) EpochAt(offset int64) int32 {
	i := sort.Search(len(l.epochs), func(i int) bool { return l.epochs[i].Start > offset }) - 1
	if i < 0 {
		return -1
	}
	return l.epochs[i].Epoch
}

// EndOffsetFor answers Kafka's OffsetForLeaderEpoch question: the largest epoch at
// or below the one asked for, and the offset at which that epoch ended (the start
// of the next epoch, or the log end for the newest). Both are -1 if the log knows
// no epoch that old.
func (l *Log) EndOffsetFor(epoch int32) (int32, int64) {
	i := sort.Search(len(l.epochs), func(i int) bool { return l.epochs[i].Epoch > epoch }) - 1
	if i < 0 {
		return -1, -1
	}
	if i == len(l.epochs)-1 {
		return l.epochs[i].Epoch, l.end
	}
	return l.epochs[i].Epoch, l.epochs[i+1].Start
}

// LastPosition is the position of the whole log: its end offset and newest epoch
// (-1 if no epoch was ever started). Raft elections compare these, epoch first.
func (l *Log) LastPosition() (offset int64, epoch int32) { return l.end, l.LastEpoch() }

// Holds reports whether the position (offset, epoch) is a cut of this log
// (DESIGN.md 6.2): the epoch table has the epoch, and the epoch's range, from its
// start to the start of the next epoch or the log end, includes the offset. Epoch
// -1 names the cut before the first epoch entry. Only the epoch table and the log
// end are consulted, never the bytes.
func (l *Log) Holds(offset int64, epoch int32) bool {
	if offset < 0 || offset > l.end {
		return false
	}
	if epoch < 0 {
		return len(l.epochs) == 0 || offset <= l.epochs[0].Start
	}
	i := sort.Search(len(l.epochs), func(i int) bool { return l.epochs[i].Epoch >= epoch })
	if i == len(l.epochs) || l.epochs[i].Epoch != epoch {
		return false
	}
	next := l.end
	if i+1 < len(l.epochs) {
		next = l.epochs[i+1].Start
	}
	return l.epochs[i].Start <= offset && offset <= next
}

// ---------------------------------------------------------------- truncate, retain, close

// TruncateTo removes every batch at or after offset, which must be a batch
// boundary, and every epoch entry that starts after it; entries that start exactly
// at offset stay. Raft needs the stricter TruncateToPosition.
func (l *Log) TruncateTo(offset int64) error {
	if offset < 0 || offset > l.end {
		return ErrOutOfRange
	}
	epoch := int32(-1)
	for _, e := range l.epochs {
		if e.Start <= offset {
			epoch = e.Epoch
		}
	}
	return l.truncate(offset, epoch)
}

// TruncateToPosition cuts the log back to the position (offset, epoch), which it
// must hold: batches at or after offset go, and so does every epoch entry newer
// than epoch, including entries that start exactly at offset (markers of leaders
// whose entries are being removed). A follower uses it to drop a suffix that
// conflicts with its leader's log.
//
// A truncation that removes batches is announced by a marker file before anything
// is touched and finished by Open if a crash interrupts it, so a restarted node
// sees either the log before or the log after, never something in between.
func (l *Log) TruncateToPosition(offset int64, epoch int32) error {
	if !l.Holds(offset, epoch) {
		return fmt.Errorf("%w: the log does not hold position (%d, epoch %d)", ErrOutOfRange, offset, epoch)
	}
	return l.truncate(offset, epoch)
}

func (l *Log) truncate(offset int64, epoch int32) error {
	if l.failed != nil {
		return l.failed
	}
	if err := l.Flush(); err != nil {
		return err
	}
	if offset < l.Start() || offset > l.end {
		return ErrOutOfRange
	}
	keep := len(l.epochs)
	for keep > 0 && l.epochs[keep-1].Epoch > epoch {
		keep--
	}
	if offset == l.end {
		if keep == len(l.epochs) {
			return nil
		}
		l.epochs = l.epochs[:keep]
		if err := l.writeEpochs(); err != nil {
			return l.fail(err)
		}
		return nil
	}
	i := l.segmentFor(offset)
	s := l.segs[i]
	pos, err := l.seek(s, offset)
	if err != nil {
		return err
	}
	if pos < s.size {
		var hdr [record.HeaderSize]byte
		if _, err := s.file.ReadAt(hdr[:], pos); err != nil {
			return err
		}
		if h, _ := record.ParseHeader(hdr[:]); h.BaseOffset < offset {
			return ErrNotBoundary
		}
	}
	// Removing segments and cutting a file are several disk operations, and a crash
	// between them can leave a state that is no cut of any log (a shortened segment
	// followed by later ones, which recovery would refuse). The intent is therefore
	// made durable first; Open finishes a truncation it finds announced.
	if err := WriteFileAtomic(l.fs, l.dir, truncateMarker, []byte(fmt.Sprintf("%d %d\n", offset, epoch))); err != nil {
		return l.fail(err)
	}
	for _, dead := range l.segs[i+1:] {
		if err := l.removeSegment(dead); err != nil {
			return l.fail(err)
		}
	}
	l.segs = l.segs[:i+1]
	if err := s.file.Truncate(pos); err != nil {
		return l.fail(err)
	}
	if err := l.rescan(s, pos); err != nil {
		return l.fail(err)
	}
	if err := s.file.Sync(); err != nil {
		return l.fail(err)
	}
	l.end = offset
	l.synced = offset
	l.epochs = l.epochs[:keep]
	if err := l.writeEpochs(); err != nil {
		return l.fail(err)
	}
	if err := l.fs.SyncDir(l.dir); err != nil {
		return l.fail(err)
	}
	if err := l.fs.Remove(l.path(truncateMarker)); err != nil {
		return l.fail(err)
	}
	if err := l.fs.SyncDir(l.dir); err != nil {
		return l.fail(err)
	}
	return nil
}

// finishTruncation completes, at file level, a truncation that was announced by a
// marker file and interrupted by a crash. It runs at the start of Open, before any
// segment is trusted, and is safe to repeat.
func finishTruncation(fs FS, dir string, names []string) error {
	raw, err := ReadFile(fs, dir+"/"+truncateMarker)
	if err != nil {
		return err
	}
	var offset int64
	var epoch int32
	if _, err := fmt.Sscanf(string(raw), "%d %d", &offset, &epoch); err != nil {
		return fmt.Errorf("storage: unreadable truncation marker in %s: %v", dir, err)
	}
	var bases []int64
	have := map[string]bool{}
	for _, n := range names {
		have[n] = true
		if strings.HasSuffix(n, logSuffix) && len(n) == segNameWidth+len(logSuffix) {
			if b, err := strconv.ParseInt(strings.TrimSuffix(n, logSuffix), 10, 64); err == nil {
				bases = append(bases, b)
			}
		}
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	remove := func(name string) error {
		if !have[name] {
			return nil
		}
		return fs.Remove(dir + "/" + name)
	}
	cut := int64(-1) // base of the segment that contains the cut
	for i, base := range bases {
		if base < offset || i == 0 {
			cut = base
			continue
		}
		for _, suffix := range []string{logSuffix, indexSuffix, timeSuffix} {
			if err := remove(segName(base, suffix)); err != nil {
				return err
			}
		}
	}
	if cut >= 0 {
		// Walk the batch headers to the first batch at or beyond the cut (or the
		// first thing that is not a batch) and end the file there. The segment
		// becomes the active one, so Open's ordinary scan validates what is left.
		f, err := fs.Open(dir+"/"+segName(cut, logSuffix), false)
		if err != nil {
			return err
		}
		size, err := f.Size()
		pos := int64(0)
		var hdr [record.HeaderSize]byte
		for err == nil && pos+record.HeaderSize <= size {
			if _, rerr := f.ReadAt(hdr[:], pos); rerr != nil {
				err = rerr
				break
			}
			h, perr := record.ParseHeader(hdr[:])
			if perr != nil || h.BaseOffset >= offset || pos+int64(h.Size()) > size {
				break
			}
			pos += int64(h.Size())
		}
		if err == nil {
			err = f.Truncate(pos)
		}
		if err == nil {
			err = f.Sync()
		}
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
		for _, suffix := range []string{indexSuffix, timeSuffix} {
			if err := remove(segName(cut, suffix)); err != nil {
				return err
			}
		}
	}
	// The epoch table: drop what the truncation meant to drop. A damaged table is
	// left for Open to rebuild from the batches that remain.
	l := &Log{fs: fs, dir: dir}
	if intact, err := l.loadEpochs(); err != nil {
		return err
	} else if intact {
		keep := len(l.epochs)
		for keep > 0 && l.epochs[keep-1].Epoch > epoch {
			keep--
		}
		if keep != len(l.epochs) {
			l.epochs = l.epochs[:keep]
			if err := l.writeEpochs(); err != nil {
				return err
			}
		}
	}
	if err := fs.SyncDir(dir); err != nil {
		return err
	}
	if err := fs.Remove(dir + "/" + truncateMarker); err != nil {
		return err
	}
	return fs.SyncDir(dir)
}

func (l *Log) removeSegment(s *segment) error {
	// Close before removing: Windows cannot delete an open file. Nothing here is
	// memory-mapped, which is what makes Kafka itself fail at this step on Windows.
	if err := s.file.Close(); err != nil {
		return err
	}
	for _, suffix := range []string{logSuffix, indexSuffix, timeSuffix} {
		if err := l.fs.Remove(l.path(segName(s.base, suffix))); err != nil {
			return err
		}
	}
	return nil
}

// Retain applies the retention limits at wall-clock time nowMs: whole segments are
// removed from the front while the log is over its size limit or the segment's
// newest record is older than the time limit. The active segment and anything at
// or above upTo (the high watermark) are never removed. It returns the number of
// segments removed.
func (l *Log) Retain(nowMs int64, upTo int64) (int, error) {
	if l.failed != nil {
		return 0, l.failed
	}
	removed := 0
	total := l.Size()
	for len(l.segs) > 1 {
		s := l.segs[0]
		if s.next > upTo {
			break
		}
		tooBig := l.cfg.RetentionBytes >= 0 && total > l.cfg.RetentionBytes
		tooOld := l.cfg.RetentionMs >= 0 && s.maxTs != noTimestamp && nowMs-s.maxTs > l.cfg.RetentionMs
		if !tooBig && !tooOld {
			break
		}
		if err := l.removeSegment(s); err != nil {
			return removed, l.fail(err)
		}
		total -= s.size
		l.segs = l.segs[1:]
		removed++
	}
	if removed == 0 {
		return 0, nil
	}
	// Epochs that ended before the new start collapse into the one in force there.
	start := l.Start()
	for len(l.epochs) > 1 && l.epochs[1].Start <= start {
		l.epochs = l.epochs[1:]
	}
	if len(l.epochs) > 0 && l.epochs[0].Start < start {
		l.epochs[0].Start = start
	}
	if err := l.writeEpochs(); err != nil {
		return removed, l.fail(err)
	}
	return removed, l.fs.SyncDir(l.dir)
}

// Close syncs the log, writes the active segment's indexes and leaves a marker
// that tells the next Open no recovery scan is needed.
func (l *Log) Close() error {
	var first error
	if l.failed == nil {
		if err := l.sealActive(); err != nil {
			first = err
		} else if err := WriteFileAtomic(l.fs, l.dir, cleanMarker, []byte("clean\n")); err != nil {
			first = err
		}
	}
	for _, s := range l.segs {
		if err := s.file.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// Abandon closes the file handles without syncing or marking the shutdown clean,
// as a crash would. Tests and the simulator use it before reopening.
func (l *Log) Abandon() {
	l.Flush() // a crash keeps what was written; "written" is what the caller was told
	for _, s := range l.segs {
		s.file.Close()
	}
}

// Delete closes the log and removes its directory.
func (l *Log) Delete() error {
	for _, s := range l.segs {
		s.file.Close()
	}
	return l.fs.RemoveAll(l.dir)
}
