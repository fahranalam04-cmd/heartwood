package storage

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/fahranalam04-cmd/heartwood/internal/record"
)

// batchOf builds a batch of n records whose timestamps are ts, ts+1, ...
func batchOf(n int, ts int64, fill byte, valueLen int) []byte {
	recs := make([]record.SimpleRecord, n)
	for i := range recs {
		recs[i] = record.SimpleRecord{Key: []byte(fmt.Sprintf("k%d", i)), Value: bytes.Repeat([]byte{fill}, valueLen), TimestampDelta: int64(i)}
	}
	return record.Build(ts, false, recs)
}

func smallConfig() Config {
	c := DefaultConfig()
	c.SegmentBytes = 2000
	c.IndexIntervalBytes = 300
	return c
}

func mustOpen(t *testing.T, fs FS, cfg Config) *Log {
	t.Helper()
	l, err := Open(fs, "p", cfg)
	if err != nil {
		t.Fatal(err)
	}
	if l.LastEpoch() < 0 && !noEpoch {
		if err := l.StartEpoch(0); err != nil {
			t.Fatal(err)
		}
	}
	return l
}

// noEpoch stops mustOpen from starting epoch 0 on a new log (the epoch-table test
// wants to start from an empty table).
var noEpoch bool

// readAll returns every batch in [l.Start(), upTo) by repeated Read calls.
func readAll(t *testing.T, l *Log, upTo int64, maxBytes int) [][]byte {
	t.Helper()
	var out [][]byte
	off := l.Start()
	for off < upTo {
		b, err := l.Read(off, maxBytes, upTo)
		if err != nil {
			t.Fatalf("Read(%d): %v", off, err)
		}
		if b == nil {
			break
		}
		for len(b) > 0 {
			h, err := record.ParseHeader(b)
			if err != nil {
				t.Fatalf("Read(%d) returned a partial batch: %v", off, err)
			}
			out = append(out, b[:h.Size()])
			off = h.NextOffset()
			b = b[h.Size():]
		}
	}
	return out
}

func TestAppendReadRollReopen(t *testing.T) {
	for _, fsName := range []string{"mem", "os"} {
		t.Run(fsName, func(t *testing.T) {
			var fs FS = NewMemFS()
			if fsName == "os" {
				fs = OSFS{Root: t.TempDir()}
			}
			l := mustOpen(t, fs, smallConfig())
			var want [][]byte
			next := int64(0)
			for i := 0; i < 60; i++ {
				b := batchOf(1+i%4, int64(1000+i*10), byte(i), 40+i)
				base, last, err := l.Append(b)
				if err != nil {
					t.Fatal(err)
				}
				if base != next || last != next+int64(i%4) {
					t.Fatalf("batch %d got offsets %d..%d, want base %d", i, base, last, next)
				}
				next = last + 1
				want = append(want, b)
			}
			if l.Segments() < 4 {
				t.Fatalf("expected several segments, have %d", l.Segments())
			}
			if l.Synced() >= l.End() {
				t.Fatal("unsynced appends reported durable")
			}
			check := func(l *Log) {
				t.Helper()
				for _, maxBytes := range []int{1, 500, 1 << 20} {
					got := readAll(t, l, l.End(), maxBytes)
					if len(got) != len(want) {
						t.Fatalf("maxBytes=%d: read %d batches, want %d", maxBytes, len(got), len(want))
					}
					for i := range want {
						if !bytes.Equal(got[i], want[i]) {
							t.Fatalf("batch %d differs", i)
						}
						if _, err := record.Validate(got[i]); err != nil {
							t.Fatalf("batch %d: %v", i, err)
						}
					}
				}
				// Reading from the middle of a batch returns that batch.
				for off := l.Start(); off < l.End(); off++ {
					b, err := l.Read(off, 1, l.End())
					h, perr := record.ParseHeader(b)
					if err != nil || perr != nil || h.BaseOffset > off || h.LastOffset() < off {
						t.Fatalf("Read(%d) -> batch %d..%d, err %v %v", off, h.BaseOffset, h.LastOffset(), err, perr)
					}
				}
			}
			check(l)
			// Nothing is served at or above the bound (the high watermark).
			if b, _ := l.Read(0, 1<<20, 5); len(b) > 0 {
				for len(b) > 0 {
					h, _ := record.ParseHeader(b)
					if h.LastOffset() >= 5 {
						t.Fatalf("Read crossed the bound: batch ends at %d", h.LastOffset())
					}
					b = b[h.Size():]
				}
			}
			if _, err := l.Read(l.End()+1, 10, l.End()); !errors.Is(err, ErrOutOfRange) {
				t.Fatalf("read past the end: %v", err)
			}
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			l = mustOpen(t, fs, smallConfig())
			if !l.Recovered.Clean || l.End() != next || l.Synced() != next {
				t.Fatalf("clean reopen: %+v end=%d durable=%d want %d", l.Recovered, l.End(), l.Synced(), next)
			}
			check(l)
			l.Abandon()
			l = mustOpen(t, fs, smallConfig()) // no marker now: full scan of the active segment
			if l.Recovered.Clean || l.End() != next {
				t.Fatalf("unclean reopen: %+v end=%d", l.Recovered, l.End())
			}
			check(l)
			l.Close()
		})
	}
}

func TestOffsetForTimestamp(t *testing.T) {
	l := mustOpen(t, NewMemFS(), smallConfig())
	// 40 batches of 5 records; record i (global) has timestamp 10_000 + 100*i.
	for b := 0; b < 40; b++ {
		recs := make([]record.SimpleRecord, 5)
		for i := range recs {
			recs[i] = record.SimpleRecord{Value: bytes.Repeat([]byte{1}, 60), TimestampDelta: int64(100 * i)}
		}
		if _, _, err := l.Append(record.Build(int64(10_000+500*b), false, recs)); err != nil {
			t.Fatal(err)
		}
	}
	for i := int64(0); i < 200; i += 7 {
		for _, delta := range []int64{0, -1, -99} { // exact hit, and just after the previous record
			off, ts, found, err := l.OffsetForTimestamp(10_000+100*i+delta, l.End())
			if err != nil || !found || off != i || ts != 10_000+100*i {
				t.Fatalf("timestamp of record %d (delta %d): got offset %d ts %d found %v err %v", i, delta, off, ts, found, err)
			}
		}
	}
	if _, _, found, _ := l.OffsetForTimestamp(10_000+100*200, l.End()); found {
		t.Fatal("found an offset for a timestamp after the last record")
	}
	if off, _, found, _ := l.OffsetForTimestamp(0, l.End()); !found || off != 0 {
		t.Fatalf("timestamp before the first record: %d %v", off, found)
	}
	// The bound hides what is above it.
	if _, _, found, _ := l.OffsetForTimestamp(10_000+100*150, 100); found {
		t.Fatal("lookup crossed the high watermark")
	}
	if ts, off, found, err := l.MaxTimestamp(); err != nil || !found || ts != 10_000+100*199 || off != 199 {
		t.Fatalf("MaxTimestamp: %d %d %v %v", ts, off, found, err)
	}
}

func TestEpochTable(t *testing.T) {
	fs := NewMemFS()
	noEpoch = true
	defer func() { noEpoch = false }()
	l := mustOpen(t, fs, smallConfig())
	if l.LastEpoch() != -1 || l.EpochAt(0) != -1 {
		t.Fatal("empty table")
	}
	if _, _, err := l.Append(batchOf(1, 1, 1, 10)); !errors.Is(err, ErrEpoch) {
		t.Fatalf("append with no epoch started: %v", err)
	}
	add := func(n int, epoch int32) {
		if l.LastEpoch() != epoch {
			t.Fatalf("test expects epoch %d, log is in %d", epoch, l.LastEpoch())
		}
		for i := 0; i < n; i++ {
			if _, _, err := l.Append(batchOf(1, 1, 1, 10)); err != nil {
				t.Fatal(err)
			}
		}
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(l.StartEpoch(1))
	add(10, 1) // offsets 0..9
	must(l.StartEpoch(3))
	must(l.StartEpoch(4)) // epoch 3 is zero-width: a leader that wrote nothing
	add(5, 4)             // offsets 10..14
	if err := l.StartEpoch(4); !errors.Is(err, ErrEpoch) {
		t.Fatalf("repeated epoch: %v", err)
	}
	for off, want := range map[int64]int32{0: 1, 9: 1, 10: 4, 14: 4} {
		if got := l.EpochAt(off); got != want {
			t.Errorf("EpochAt(%d) = %d, want %d", off, got, want)
		}
	}
	type ans struct {
		epoch int32
		end   int64
	}
	for ask, want := range map[int32]ans{0: {-1, -1}, 1: {1, 10}, 2: {1, 10}, 3: {3, 10}, 4: {4, 15}, 9: {4, 15}} {
		if e, end := l.EndOffsetFor(ask); (ans{e, end}) != want {
			t.Errorf("EndOffsetFor(%d) = %d,%d want %+v", ask, e, end, want)
		}
	}
	must(l.Close())
	l = mustOpen(t, fs, smallConfig())
	if got := l.Epochs(); len(got) != 3 || got[2] != (EpochEntry{4, 10}) {
		t.Fatalf("epochs after reopen: %v", got)
	}
	// Truncating into epoch 1 drops the later epochs.
	must(l.TruncateTo(6))
	if l.End() != 6 || l.LastEpoch() != 1 {
		t.Fatalf("after truncate: end %d epochs %v", l.End(), l.Epochs())
	}
	add(1, 1)
	if base, _, _ := l.Append(batchOf(1, 1, 1, 10)); base != 7 {
		t.Fatalf("append after truncate got offset %d", base)
	}
}

func TestTruncateTo(t *testing.T) {
	fs := NewMemFS()
	l := mustOpen(t, fs, smallConfig())
	var want [][]byte
	for i := 0; i < 50; i++ {
		b := batchOf(2, int64(i), byte(i), 100)
		l.Append(b)
		want = append(want, b)
	}
	if err := l.TruncateTo(31); !errors.Is(err, ErrNotBoundary) {
		t.Fatalf("truncate inside a batch: %v", err)
	}
	for _, to := range []int64{60, 30, 30, 2, 0} {
		if err := l.TruncateTo(to); err != nil {
			t.Fatalf("TruncateTo(%d): %v", to, err)
		}
		got := readAll(t, l, l.End(), 1<<20)
		if l.End() != to || len(got) != int(to/2) {
			t.Fatalf("after TruncateTo(%d): end %d, %d batches", to, l.End(), len(got))
		}
		for i := range got {
			if !bytes.Equal(got[i], want[i]) {
				t.Fatalf("batch %d changed", i)
			}
		}
	}
	// The log is usable after truncating to empty, and survives a reopen.
	l.Append(batchOf(3, 9, 9, 10))
	l.Close()
	l = mustOpen(t, fs, smallConfig())
	if l.End() != 3 || l.Start() != 0 {
		t.Fatalf("reopen after truncate: %d..%d", l.Start(), l.End())
	}
}

func TestRetention(t *testing.T) {
	fs := NewMemFS()
	cfg := smallConfig()
	cfg.RetentionBytes = 5000
	cfg.RetentionMs = -1
	l := mustOpen(t, fs, cfg)
	for i := 0; i < 100; i++ {
		if i == 50 {
			l.Sync()
			l.StartEpoch(1)
		}
		l.Append(batchOf(1, int64(1000*i), byte(i), 150))
	}
	before := l.Segments()
	// Nothing above the bound may go, even though the log is over its size limit.
	if n, err := l.Retain(0, 0); n != 0 || err != nil {
		t.Fatalf("retention removed %d segments above the high watermark (%v)", n, err)
	}
	n, err := l.Retain(0, l.End())
	if err != nil || n == 0 || l.Segments() != before-n {
		t.Fatalf("size retention: removed %d (%v)", n, err)
	}
	if l.Size() > cfg.RetentionBytes+cfg.SegmentBytes || l.Start() == 0 {
		t.Fatalf("after size retention: size %d start %d", l.Size(), l.Start())
	}
	if _, err := l.Read(0, 10, l.End()); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("read below the log start: %v", err)
	}
	if b, err := l.Read(l.Start(), 10, l.End()); err != nil || b == nil {
		t.Fatalf("read at the log start: %v", err)
	}
	if e := l.Epochs(); e[0].Start < l.Start() && len(e) > 1 {
		t.Fatalf("epoch table still points below the log start: %v (start %d)", e, l.Start())
	}
	// Time retention: everything older than 20 s before "now" goes, except the active segment.
	l.cfg.RetentionBytes, l.cfg.RetentionMs = -1, 20_000
	if _, err := l.Retain(99_000+1, l.End()); err != nil {
		t.Fatal(err)
	}
	if off, _, found, _ := l.OffsetForTimestamp(0, l.End()); !found || off != l.Start() {
		t.Fatalf("first offset after time retention: %d (start %d)", off, l.Start())
	}
	first, _ := l.Read(l.Start(), 1, l.End())
	h, _ := record.ParseHeader(first)
	if h.MaxTimestamp < 99_000-20_000-int64(cfg.SegmentBytes/150)*1000 {
		t.Fatalf("time retention kept a batch from t=%d", h.MaxTimestamp)
	}
	start, end := l.Start(), l.End()
	l.Close()
	l = mustOpen(t, fs, cfg)
	if l.Start() != start || l.End() != end {
		t.Fatalf("reopen after retention: %d..%d, want %d..%d", l.Start(), l.End(), start, end)
	}
}

func TestDiskErrorsFailTheLog(t *testing.T) {
	fs := NewMemFS()
	l := mustOpen(t, fs, smallConfig())
	l.Append(batchOf(1, 1, 1, 10))
	fs.FailSyncs = true
	if err := l.Sync(); !errors.Is(err, ErrFailed) {
		t.Fatalf("sync error not surfaced: %v", err)
	}
	if l.Synced() != 0 {
		t.Fatal("a failed sync advanced the durable offset")
	}
	fs.FailSyncs = false
	if _, _, err := l.Append(batchOf(1, 1, 1, 10)); !errors.Is(err, ErrFailed) {
		t.Fatalf("append after failure: %v", err)
	}
}

// TestDamagedEpochTableNeverCostsData: recovery checks batches against the epoch
// table, so a table that is lost or damaged must not be believed. Whatever
// happens to the "epochs" file, every synced batch survives and the table is
// rebuilt from the batches.
func TestDamagedEpochTableNeverCostsData(t *testing.T) {
	damages := map[string]func(fs *MemFS){
		"removed":   func(fs *MemFS) { fs.Remove("p/epochs"); fs.SyncDir("p") },
		"truncated": func(fs *MemFS) { b, _ := fs.Contents("p/epochs"); fs.SetContents("p/epochs", b[:len(b)/2]) },
		"bit flip":  func(fs *MemFS) { b, _ := fs.Contents("p/epochs"); b[len(b)/3] ^= 4; fs.SetContents("p/epochs", b) },
		"last line lost": func(fs *MemFS) {
			b, _ := fs.Contents("p/epochs")
			lines := bytes.Split(bytes.TrimSuffix(b, []byte("\n")), []byte("\n"))
			// Drop the newest epoch but keep a well-formed trailer line: only the checksum can tell.
			kept := append(append([][]byte{}, lines[:len(lines)-2]...), lines[len(lines)-1])
			fs.SetContents("p/epochs", append(bytes.Join(kept, []byte("\n")), '\n'))
		},
		"empty": func(fs *MemFS) { fs.SetContents("p/epochs", nil) },
	}
	for name, damage := range damages {
		for _, clean := range []bool{true, false} {
			fs := NewMemFS()
			l := mustOpen(t, fs, smallConfig()) // epoch 0
			var want [][]byte
			add := func(n int) {
				for i := 0; i < n; i++ {
					b := batchOf(2, int64(len(want)), byte(len(want)), 120)
					if _, _, err := l.Append(b); err != nil {
						t.Fatal(err)
					}
					want = append(want, b)
				}
			}
			add(20)
			l.Sync()
			l.StartEpoch(3)
			l.StartEpoch(4) // epoch 3 is zero-width
			add(20)
			l.Sync()
			l.StartEpoch(7)
			add(5)
			if clean {
				l.Close()
			} else {
				l.Sync()
				l.Abandon()
			}
			damage(fs)
			l = mustOpen(t, fs, smallConfig())
			if !l.Recovered.EpochsRebuilt {
				t.Fatalf("%s (clean=%v): a damaged epoch table was accepted", name, clean)
			}
			got := readAll(t, l, l.End(), 1<<20)
			if len(got) != len(want) || l.End() != 90 {
				t.Fatalf("%s (clean=%v): %d of %d batches survive, log ends at %d", name, clean, len(got), len(want), l.End())
			}
			for i := range got {
				if !bytes.Equal(got[i], want[i]) {
					t.Fatalf("%s: batch %d changed", name, i)
				}
			}
			if e := fmt.Sprint(l.Epochs()); e != "[{0 0} {4 40} {7 80}]" {
				t.Fatalf("%s (clean=%v): rebuilt table %s", name, clean, e)
			}
			if base, _, err := l.Append(batchOf(1, 1, 1, 10)); err != nil || base != 90 {
				t.Fatalf("%s: append after rebuild: %d %v", name, base, err)
			}
			// The rebuilt table is itself durable and intact.
			l.Close()
			if l = mustOpen(t, fs, smallConfig()); l.Recovered.EpochsRebuilt || l.End() != 91 {
				t.Fatalf("%s: second open: %+v end %d", name, l.Recovered, l.End())
			}
		}
	}
}

// keyedBatch builds a batch whose records carry the given keys; the value records
// which write of that key it is.
func keyedBatch(ts int64, version int, keys ...string) []byte {
	recs := make([]record.SimpleRecord, len(keys))
	for i, k := range keys {
		recs[i] = record.SimpleRecord{Key: []byte(k), Value: []byte(fmt.Sprintf("%s=v%d-%s", k, version, strings.Repeat("x", 60)))}
	}
	return record.Build(ts, false, recs)
}

// latestPerKey reads the whole log and returns, for every key, the offset and
// value of its last record, plus every (offset, key) present.
func latestPerKey(t *testing.T, l *Log) (latest map[string]string, offsets map[int64]string) {
	t.Helper()
	latest, offsets = map[string]string{}, map[int64]string{}
	for _, b := range readAll(t, l, l.End(), 1<<20) {
		h, err := record.ParseHeader(b)
		if err != nil || !record.VerifyCRC(b) {
			t.Fatalf("invalid batch in compacted log: %v", err)
		}
		if err := record.EachRecord(b, func(r record.Record) bool {
			off := h.BaseOffset + int64(r.OffsetDelta)
			latest[string(r.Key)] = fmt.Sprintf("%d:%s", off, r.Value)
			offsets[off] = string(r.Key)
			return true
		}); err != nil {
			t.Fatal(err)
		}
	}
	return latest, offsets
}

func buildCompactable(t *testing.T, fs FS) (*Log, map[string]int64) {
	t.Helper()
	cfg := smallConfig()
	cfg.Compacted = true
	l := mustOpen(t, fs, cfg)
	last := map[string]int64{}
	for i := 0; i < 120; i++ {
		keys := []string{fmt.Sprintf("k%d", i%7), fmt.Sprintf("k%d", (i*3)%11), fmt.Sprintf("once-%d", i/40)}
		base, _, err := l.Append(keyedBatch(int64(i), i, keys...))
		if err != nil {
			t.Fatal(err)
		}
		for j, k := range keys {
			last[k] = base + int64(j)
		}
	}
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	return l, last
}

func TestCompactKeepsTheLatestRecordOfEveryKey(t *testing.T) {
	fs := NewMemFS()
	l, last := buildCompactable(t, fs)
	before, beforeOffsets := latestPerKey(t, l)
	sizeBefore, activeBase := l.Size(), l.active().base
	keep := func(offset int64, r record.Record) bool { return last[string(r.Key)] == offset }
	dropped, err := l.Compact(keep)
	if err != nil || dropped == 0 {
		t.Fatalf("compact: dropped %d, err %v", dropped, err)
	}
	check := func(l *Log, what string) {
		t.Helper()
		after, afterOffsets := latestPerKey(t, l)
		if len(after) != len(before) {
			t.Fatalf("%s: %d keys, had %d", what, len(after), len(before))
		}
		for k, v := range before {
			if after[k] != v {
				t.Fatalf("%s: key %s is now %q, was %q", what, k, after[k], v)
			}
		}
		for off, k := range afterOffsets {
			if beforeOffsets[off] != k {
				t.Fatalf("%s: offset %d holds key %q, held %q before: offsets moved", what, off, k, beforeOffsets[off])
			}
			if off < activeBase && last[k] != off {
				t.Fatalf("%s: a superseded record of %s survives at %d in a sealed segment", what, k, off)
			}
		}
		if l.End() != 360 {
			t.Fatalf("%s: log end %d, want 360", what, l.End())
		}
	}
	check(l, "after compaction")
	if l.Size() >= sizeBefore/2 {
		t.Fatalf("compaction freed too little: %d -> %d bytes", sizeBefore, l.Size())
	}
	if again, _ := l.Compact(keep); again != 0 {
		t.Fatalf("a second pass dropped %d more records", again)
	}
	// Appends continue, and both kinds of reopen see the compacted log.
	if base, _, err := l.Append(keyedBatch(999, 999, "k1")); err != nil || base != 360 {
		t.Fatalf("append after compaction: %d %v", base, err)
	}
	l.TruncateTo(360)
	l.Close()
	cfg := smallConfig()
	cfg.Compacted = true
	l = mustOpen(t, fs, cfg)
	check(l, "after a clean reopen")
	l.Abandon()
	l = mustOpen(t, fs, cfg)
	check(l, "after an unclean reopen")
}

// TestCompactionInterruptedAtEveryStep stops the disk after each successive
// operation of a compaction pass, crashes, and reopens. Wherever it stopped, the
// log must be valid and must still hold the latest record of every key.
func TestCompactionInterruptedAtEveryStep(t *testing.T) {
	cfg := smallConfig()
	cfg.Compacted = true
	interrupted := 0
	for stopAfter := 1; ; stopAfter++ {
		fs := NewMemFS()
		l, last := buildCompactable(t, fs)
		before, _ := latestPerKey(t, l)
		fs.DieAfter = stopAfter
		_, err := l.Compact(func(offset int64, r record.Record) bool { return last[string(r.Key)] == offset })
		died := fs.FailWrites
		fs.DieAfter, fs.FailWrites, fs.FailSyncs = 0, false, false
		l.Abandon()
		fs.Crash(pcg{rand.New(rand.NewPCG(uint64(stopAfter), 5))}, true)
		reopened, oerr := Open(fs, "p", cfg)
		if oerr != nil {
			t.Fatalf("stopped after %d operations: reopen failed: %v", stopAfter, oerr)
		}
		after, _ := latestPerKey(t, reopened)
		for k, v := range before {
			if after[k] != v {
				t.Fatalf("stopped after %d operations: key %s is %q, was %q", stopAfter, k, after[k], v)
			}
		}
		if reopened.End() != 360 {
			t.Fatalf("stopped after %d operations: log end %d", stopAfter, reopened.End())
		}
		reopened.Abandon()
		if !died {
			if err != nil {
				t.Fatalf("compaction failed without the disk dying: %v", err)
			}
			break // the pass ran to completion: every step has been covered
		}
		interrupted++
	}
	if interrupted < 10 {
		t.Fatalf("only %d interruption points were exercised", interrupted)
	}
	t.Logf("compaction interrupted at %d different points; the log survived each", interrupted)
}
