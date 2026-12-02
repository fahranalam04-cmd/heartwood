package storage

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"
)

// positionLog builds the log the position tests share:
//
//	epoch 1 starts at 0, batches at offsets 0..9
//	epoch 3 starts at 10 and is zero-width (a leader that wrote nothing)
//	epoch 4 starts at 10, batches at offsets 10..19
//	epoch 6 starts at 20 and is zero-width, at the very end
func positionLog(t *testing.T, fs FS) *Log {
	t.Helper()
	noEpoch = true
	defer func() { noEpoch = false }()
	l := mustOpen(t, fs, smallConfig())
	step := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	add := func(n int) {
		for i := 0; i < n; i++ {
			_, _, err := l.Append(batchOf(1, 1, byte(l.End()), 150))
			step(err)
		}
	}
	step(l.StartEpoch(1))
	add(10)
	step(l.StartEpoch(3))
	step(l.StartEpoch(4))
	add(10)
	step(l.StartEpoch(6))
	return l
}

func TestHoldsPosition(t *testing.T) {
	l := positionLog(t, NewMemFS())
	if off, epoch := l.LastPosition(); off != 20 || epoch != 6 {
		t.Fatalf("last position (%d, %d), want (20, 6)", off, epoch)
	}
	type pos struct {
		offset int64
		epoch  int32
	}
	held := []pos{{0, -1}, {0, 1}, {5, 1}, {10, 1}, {10, 3}, {10, 4}, {11, 4}, {20, 4}, {20, 6}}
	notHeld := []pos{
		{1, -1},          // offset 1 is after the first marker
		{11, 1}, {20, 1}, // epoch 1 ended at 10
		{9, 3}, {11, 3}, // the zero-width epoch covers offset 10 only
		{9, 4},           // epoch 4 starts at 10
		{19, 6}, {21, 6}, // before its start; beyond the log end
		{5, 2}, {10, 5}, {20, 7}, // epochs the log never saw
		{-1, 1},
	}
	for _, p := range held {
		if !l.Holds(p.offset, p.epoch) {
			t.Errorf("Holds(%d, %d) = false, want true", p.offset, p.epoch)
		}
	}
	for _, p := range notHeld {
		if l.Holds(p.offset, p.epoch) {
			t.Errorf("Holds(%d, %d) = true, want false", p.offset, p.epoch)
		}
	}
	empty, err := Open(NewMemFS(), "q", smallConfig())
	if err != nil {
		t.Fatal(err)
	}
	if !empty.Holds(0, -1) || empty.Holds(0, 0) || empty.Holds(1, -1) {
		t.Error("an empty log holds exactly the position (0, -1)")
	}
}

func TestTruncateToPosition(t *testing.T) {
	cases := []struct {
		offset     int64
		epoch      int32
		wantEpochs string
	}{
		{20, 6, "[{1 0} {3 10} {4 10} {6 20}]"}, // the whole log: nothing to do
		{20, 4, "[{1 0} {3 10} {4 10}]"},        // only the trailing marker goes
		{15, 4, "[{1 0} {3 10} {4 10}]"},
		{10, 4, "[{1 0} {3 10} {4 10}]"}, // every batch of epoch 4 goes, its marker stays
		{10, 3, "[{1 0} {3 10}]"},        // the marker of epoch 4 goes too, though it starts at the cut
		{10, 1, "[{1 0}]"},               // both markers at the cut go
		{4, 1, "[{1 0}]"},
		{0, 1, "[{1 0}]"},
		{0, -1, "[]"},
	}
	for _, c := range cases {
		fs := NewMemFS()
		l := positionLog(t, fs)
		if err := l.TruncateToPosition(c.offset, c.epoch); err != nil {
			t.Fatalf("TruncateToPosition(%d, %d): %v", c.offset, c.epoch, err)
		}
		check := func(l *Log, when string) {
			if l.End() != c.offset || fmt.Sprint(l.Epochs()) != c.wantEpochs {
				t.Errorf("TruncateToPosition(%d, %d) %s: end %d epochs %v, want end %d epochs %s",
					c.offset, c.epoch, when, l.End(), l.Epochs(), c.offset, c.wantEpochs)
			}
			if got := len(readAll(t, l, l.End(), 1<<20)); int64(got) != c.offset {
				t.Errorf("TruncateToPosition(%d, %d) %s: %d batches remain", c.offset, c.epoch, when, got)
			}
		}
		check(l, "in memory")
		l.Abandon()
		fs.Crash(pcg{rand.New(rand.NewPCG(1, 2))}, true)
		l = mustOpenRaw(t, fs)
		check(l, "after a crash and reopen")
		// The log is usable: a new epoch and a batch go in at the cut.
		if err := l.StartEpoch(9); err != nil {
			t.Fatal(err)
		}
		if base, _, err := l.Append(batchOf(1, 1, 1, 10)); err != nil || base != c.offset {
			t.Fatalf("append after truncation: offset %d, %v", base, err)
		}
		l.Abandon()
	}
	l := positionLog(t, NewMemFS())
	for _, bad := range [][2]int64{{11, 1}, {10, 5}, {21, 6}, {9, 4}} {
		if err := l.TruncateToPosition(bad[0], int32(bad[1])); !errors.Is(err, ErrOutOfRange) {
			t.Errorf("TruncateToPosition(%d, %d) on a log that does not hold it: %v", bad[0], bad[1], err)
		}
	}
	if l.End() != 20 || l.LastEpoch() != 6 {
		t.Error("a refused truncation changed the log")
	}
}

func mustOpenRaw(t *testing.T, fs FS) *Log {
	t.Helper()
	l, err := Open(fs, "p", smallConfig())
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// A truncation is a file cut followed by an epoch-table rewrite. Stopped after any
// single disk operation and crashed, the log must reopen as one of: the log before,
// the log after, or the batches gone with newer markers still present. All three
// are cuts of logs some leader really had (DESIGN.md 6.2), and from each of them
// repeating the truncation gives the intended result.
func TestTruncationInterruptedAtEveryStep(t *testing.T) {
	const offset, epoch = 10, 1
	interrupted := 0
	for stopAfter := 1; ; stopAfter++ {
		fs := NewMemFS()
		l := positionLog(t, fs)
		fs.DieAfter = stopAfter
		err := l.TruncateToPosition(offset, epoch)
		died := fs.FailWrites
		fs.DieAfter, fs.FailWrites, fs.FailSyncs = 0, false, false
		l.Abandon()
		fs.Crash(pcg{rand.New(rand.NewPCG(uint64(stopAfter), 7))}, true)
		l = mustOpenRaw(t, fs)
		state := fmt.Sprintf("end %d epochs %v", l.End(), l.Epochs())
		switch state {
		case "end 20 epochs [{1 0} {3 10} {4 10} {6 20}]": // nothing happened
		case "end 10 epochs [{1 0}]": // done
		case "end 10 epochs [{1 0} {3 10} {4 10}]": // cut, table not yet rewritten (recovery trimmed epoch 6)
		default:
			t.Fatalf("stopped after %d operations: reopened as %s", stopAfter, state)
		}
		if !l.Holds(offset, epoch) {
			t.Fatalf("stopped after %d operations: the log no longer holds the target position (%s)", stopAfter, state)
		}
		if err := l.TruncateToPosition(offset, epoch); err != nil {
			t.Fatalf("stopped after %d operations: repeating the truncation: %v", stopAfter, err)
		}
		if l.End() != offset || fmt.Sprint(l.Epochs()) != "[{1 0}]" {
			t.Fatalf("stopped after %d operations: repeat left end %d epochs %v", stopAfter, l.End(), l.Epochs())
		}
		l.Abandon()
		if !died {
			if err != nil {
				t.Fatalf("truncation failed without the disk dying: %v", err)
			}
			break
		}
		interrupted++
	}
	if interrupted < 5 {
		t.Fatalf("only %d interruption points were exercised", interrupted)
	}
	t.Logf("truncation interrupted at %d different points; each state was a valid cut and repairable", interrupted)
}

// StartEpoch syncs the log before recording the epoch, so no crash can leave an
// epoch entry that starts beyond the surviving log (which recovery would then have
// to drop: a lost marker, DESIGN.md 6.7).
func TestEpochEntryNeverOutlivesItsOffsets(t *testing.T) {
	for seed := uint64(0); seed < 200; seed++ {
		fs := NewMemFS()
		noEpoch = true
		l := mustOpen(t, fs, smallConfig())
		noEpoch = false
		rnd := pcg{rand.New(rand.NewPCG(seed, 11))}
		epoch := int32(0)
		var want []EpochEntry
		for i := 0; i < 30; i++ {
			if epoch == 0 || rnd.IntN(4) == 0 {
				epoch += 1 + int32(rnd.IntN(2))
				if err := l.StartEpoch(epoch); err != nil {
					t.Fatal(err)
				}
				want = append(want, EpochEntry{epoch, l.End()})
			} else if _, _, err := l.Append(batchOf(1, 1, byte(i), 100+rnd.IntN(400))); err != nil {
				t.Fatal(err)
			}
		}
		l.Abandon()
		fs.Crash(rnd, true)
		l = mustOpenRaw(t, fs)
		if fmt.Sprint(l.Epochs()) != fmt.Sprint(want) {
			t.Fatalf("seed %d: epoch table after a crash %v, want every entry recorded: %v", seed, l.Epochs(), want)
		}
		if l.End() < want[len(want)-1].Start {
			t.Fatalf("seed %d: log ends at %d, below the newest epoch's start %d", seed, l.End(), want[len(want)-1].Start)
		}
		l.Abandon()
	}
}
