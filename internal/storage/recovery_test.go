package storage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"heartwood/internal/record"
)

// This file is the storage-recovery part of gate G3. A trial writes a random
// sequence of batches (some synced, some not), damages the log's tail in one of
// several ways, reopens the log, and checks the recovery claim of DESIGN.md 4.3:
//
//	R1  every batch that was fully written and synced is still there, byte for byte;
//	R2  what is there is exactly a prefix of what was written: nothing invalid,
//	    nothing reordered, nothing invented;
//	R3  the log end is the end of that prefix, the epoch table does not point past it,
//	    and every offset can be looked up;
//	R4  the log accepts appends again, and a clean close and reopen keeps everything.
//
// The planted bug (Config.TestSkipCRC: recovery stops checking checksums) must make
// the same checks fail, or they prove nothing.

type damage int

const (
	damageCrash     damage = iota // MemFS only: lose a random part of the unsynced writes
	damageTornCrash               // MemFS only: as above, plus garbage where a write was in flight
	damageTruncate                // cut the active segment at a random byte at or after the synced point
	damageCorrupt                 // overwrite random bytes at or after the synced point
	damageGarbage                 // append random bytes after the last batch
	damageZeros                   // append zeros (a preallocated or hole-filled tail)
	numDamage
)

func (d damage) String() string {
	return [...]string{"crash", "torn-crash", "truncate", "corrupt", "append-garbage", "append-zeros"}[d]
}

type pcg struct{ *rand.Rand }

func (p pcg) IntN(n int) int { return p.Rand.IntN(n) }

type trialResult struct {
	violation     string // empty when every check held
	written       int    // batches appended
	synced        int    // of which were synced before the damage
	recovered     int    // batches present after recovery
	corruptedData bool   // the damage changed bytes inside a written, unsynced batch
}

// modifyFile rewrites a file's contents through the FS interface, the way damage
// to the medium would: no sync bookkeeping is involved for OSFS, and for MemFS the
// new contents are installed as both current and durable.
func modifyFile(t *testing.T, fs FS, path string, edit func([]byte) []byte) {
	t.Helper()
	old, err := ReadFile(fs, path)
	if err != nil || old == nil {
		t.Fatalf("read %s: %v", path, err)
	}
	data := edit(append([]byte(nil), old...))
	if m, ok := fs.(*MemFS); ok {
		m.SetContents(path, data)
		return
	}
	f, err := fs.Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
}

func recoveryTrial(t *testing.T, fs FS, dir string, seed uint64, dmg damage, plantBug bool) trialResult {
	t.Helper()
	rnd := pcg{rand.New(rand.NewPCG(seed, 0x6865617274))}
	cfg := DefaultConfig()
	cfg.SegmentBytes = int64(600 + rnd.IntN(6000))
	cfg.IndexIntervalBytes = 64 + rnd.IntN(700)
	open := func(c Config) *Log {
		l, err := Open(fs, dir, c)
		if err != nil {
			t.Fatalf("seed %d: open: %v", seed, err)
		}
		return l
	}
	l := open(cfg)
	if err := l.StartEpoch(0); err != nil {
		t.Fatal(err)
	}

	var written [][]byte           // every batch appended, as stored
	epochs := []EpochEntry{{0, 0}} // every epoch entry recorded
	syncedBatches := 0             // batches covered by a Sync
	activeSynced := int64(0)       // bytes of the active segment known synced
	epoch := int32(0)
	steps := 5 + rnd.IntN(60)
	for i := 0; i < steps; i++ {
		switch r := rnd.IntN(100); {
		case r < 70:
			b := batchOf(1+rnd.IntN(6), int64(1000+i), byte(rnd.IntN(256)), rnd.IntN(300))
			segsBefore := l.Segments()
			if _, _, err := l.Append(b); err != nil {
				t.Fatalf("seed %d: append: %v", seed, err)
			}
			written = append(written, b)
			if l.Segments() != segsBefore {
				// A roll synced everything before this batch (invariant I3).
				syncedBatches, activeSynced = len(written)-1, 0
			}
		case r < 88:
			if err := l.Sync(); err != nil {
				t.Fatalf("seed %d: sync: %v", seed, err)
			}
			syncedBatches, activeSynced = len(written), l.active().size
		case r < 94:
			// Leader change: sync, then record the new epoch (the broker's order).
			l.Sync()
			syncedBatches, activeSynced = len(written), l.active().size
			epoch++
			if err := l.StartEpoch(epoch); err != nil {
				t.Fatalf("seed %d: start epoch: %v", seed, err)
			}
			epochs = append(epochs, EpochEntry{epoch, l.End()})
		default:
			if err := l.Close(); err != nil {
				t.Fatalf("seed %d: close: %v", seed, err)
			}
			l = open(cfg)
			syncedBatches, activeSynced = len(written), l.active().size
		}
	}
	res := trialResult{written: len(written), synced: syncedBatches}
	activePath := dir + "/" + segName(l.active().base, logSuffix)
	activeSize := l.active().size
	l.Abandon()

	// ---- damage
	switch dmg {
	case damageCrash, damageTornCrash:
		fs.(*MemFS).Crash(rnd, dmg == damageTornCrash)
	case damageTruncate:
		cut := activeSynced + int64(rnd.IntN(int(activeSize-activeSynced)+1))
		modifyFile(t, fs, activePath, func(b []byte) []byte { return b[:cut] })
	case damageCorrupt:
		if activeSize > activeSynced {
			modifyFile(t, fs, activePath, func(b []byte) []byte {
				for n := 1 + rnd.IntN(4); n > 0; n-- {
					at := int(activeSynced) + rnd.IntN(int(activeSize-activeSynced))
					old := b[at]
					for b[at] == old {
						b[at] = byte(rnd.IntN(256))
					}
				}
				return b
			})
			res.corruptedData = true
		}
	case damageGarbage, damageZeros:
		modifyFile(t, fs, activePath, func(b []byte) []byte {
			for n := 1 + rnd.IntN(400); n > 0; n-- {
				v := byte(0)
				if dmg == damageGarbage {
					v = byte(rnd.IntN(256))
				}
				b = append(b, v)
			}
			return b
		})
	}

	// ---- recover and check
	rcfg := cfg
	rcfg.TestSkipCRC = plantBug
	l = open(rcfg)
	fail := func(format string, args ...any) trialResult {
		res.violation = fmt.Sprintf("seed %d damage %v: ", seed, dmg) + fmt.Sprintf(format, args...)
		l.Abandon()
		return res
	}
	var got [][]byte
	for off := l.Start(); off < l.End(); {
		b, err := l.Read(off, 1<<20, l.End())
		if err != nil || b == nil {
			return fail("R3: cannot read offset %d of a log ending at %d: %v", off, l.End(), err)
		}
		for len(b) > 0 {
			h, err := record.ParseHeader(b)
			if err != nil || h.Size() > len(b) {
				return fail("R2: unparseable batch at offset %d", off)
			}
			got = append(got, b[:h.Size()])
			off = h.NextOffset()
			b = b[h.Size():]
		}
	}
	res.recovered = len(got)
	if len(got) < syncedBatches {
		return fail("R1: %d batches were synced, only %d survive", syncedBatches, len(got))
	}
	if len(got) > len(written) {
		return fail("R2: log holds %d batches, only %d were written", len(got), len(written))
	}
	for i := range got {
		if !bytes.Equal(got[i], written[i]) {
			return fail("R2: batch %d differs from what was written", i)
		}
	}
	wantEnd := int64(0)
	if n := len(got); n > 0 {
		h, _ := record.ParseHeader(got[n-1])
		wantEnd = h.NextOffset()
	}
	if l.End() != wantEnd || l.Durable() != wantEnd {
		return fail("R3: log end %d durable %d, want %d", l.End(), l.Durable(), wantEnd)
	}
	var wantEpochs []EpochEntry
	for _, e := range epochs {
		if e.Start <= wantEnd {
			wantEpochs = append(wantEpochs, e)
		}
	}
	if fmt.Sprint(l.Epochs()) != fmt.Sprint(wantEpochs) {
		return fail("R3: epoch table %v, want %v", l.Epochs(), wantEpochs)
	}
	for off := int64(0); off < wantEnd; off += 1 + int64(rnd.IntN(3)) {
		b, err := l.Read(off, 1, wantEnd)
		h, perr := record.ParseHeader(b)
		if err != nil || perr != nil || h.BaseOffset > off || h.LastOffset() < off {
			return fail("R3: lookup of offset %d failed", off)
		}
	}
	extra := batchOf(2, 5000, 0xEE, 30)
	base, _, err := l.Append(extra)
	if err != nil || base != wantEnd {
		return fail("R4: append after recovery: offset %d err %v", base, err)
	}
	if err := l.Close(); err != nil {
		return fail("R4: close: %v", err)
	}
	l = open(cfg)
	if !l.Recovered.Clean || l.End() != wantEnd+2 {
		return fail("R4: reopen after clean close: %+v end %d", l.Recovered, l.End())
	}
	again := readAll(t, l, l.End(), 1<<20)
	if len(again) != len(got)+1 || !bytes.Equal(again[len(again)-1], extra) {
		return fail("R4: contents changed across a clean reopen")
	}
	l.Abandon()
	return res
}

type recoveryStats struct {
	Trials            int            `json:"trials"`
	Violations        int            `json:"violations"`
	ByDamage          map[string]int `json:"trials_by_damage"`
	BatchesWritten    int            `json:"batches_written"`
	BatchesSynced     int            `json:"batches_synced"`
	BatchesRecovered  int            `json:"batches_recovered"`
	UnsyncedDiscarded int            `json:"unsynced_batches_discarded"`
}

func runRecoveryTrials(t *testing.T, newFS func() (FS, string), trials int, kinds []damage, plantBug bool, seedBase uint64) (recoveryStats, []string, int) {
	stats := recoveryStats{ByDamage: map[string]int{}}
	var violations []string
	corrupting := 0
	for i := 0; i < trials; i++ {
		fs, dir := newFS()
		dmg := kinds[i%len(kinds)]
		res := recoveryTrial(t, fs, dir, seedBase+uint64(i), dmg, plantBug)
		stats.Trials++
		stats.ByDamage[dmg.String()]++
		stats.BatchesWritten += res.written
		stats.BatchesSynced += res.synced
		stats.BatchesRecovered += res.recovered
		stats.UnsyncedDiscarded += res.written - res.recovered
		if res.corruptedData {
			corrupting++
		}
		if res.violation != "" {
			stats.Violations++
			violations = append(violations, res.violation)
		}
	}
	return stats, violations, corrupting
}

func memFSFactory() (FS, string) { return NewMemFS(), "p" }

func allDamage() []damage {
	var k []damage
	for d := damage(0); d < numDamage; d++ {
		k = append(k, d)
	}
	return k
}

// trialCount scales the number of trials: a tenth with -short, and multiplied by
// HEARTWOOD_RECOVERY_SCALE for the run that writes the report.
func trialCount(n int) int {
	if testing.Short() {
		return max(n/10, 1)
	}
	if scale, err := strconv.Atoi(os.Getenv("HEARTWOOD_RECOVERY_SCALE")); err == nil && scale > 0 {
		return n * scale
	}
	return n
}

// TestRecoveryAfterTailDamage is the gate test on the simulated disk.
func TestRecoveryAfterTailDamage(t *testing.T) {
	stats, violations, _ := runRecoveryTrials(t, memFSFactory, trialCount(3000), allDamage(), false, 1)
	for _, v := range violations[:min(len(violations), 10)] {
		t.Error(v)
	}
	t.Logf("%+v", stats)
	if stats.BatchesSynced == 0 || stats.UnsyncedDiscarded == 0 {
		t.Fatalf("the trials did not exercise both kept and discarded batches: %+v", stats)
	}
	writeRecoveryReport(t, "simulated_disk", stats)
}

// TestRecoveryAfterTailDamageOnRealFiles repeats the damage kinds that do not need
// a simulated crash against real files, through the same FS interface the broker
// uses, so the result does not rest on MemFS modelling the disk correctly.
func TestRecoveryAfterTailDamageOnRealFiles(t *testing.T) {
	root := t.TempDir()
	n := 0
	factory := func() (FS, string) { n++; return OSFS{Root: root}, fmt.Sprintf("p%d", n) }
	kinds := []damage{damageTruncate, damageCorrupt, damageGarbage, damageZeros}
	stats, violations, _ := runRecoveryTrials(t, factory, trialCount(20), kinds, false, 500_000)
	for _, v := range violations[:min(len(violations), 10)] {
		t.Error(v)
	}
	t.Logf("%+v", stats)
	writeRecoveryReport(t, "real_files", stats)
}

// TestRecoveryCheckerCatchesAPlantedBug is the negative control. With checksum
// validation switched off in recovery, corruption of an unsynced batch's payload is
// no longer noticed, and check R2 must say so.
func TestRecoveryCheckerCatchesAPlantedBug(t *testing.T) {
	stats, violations, corrupting := runRecoveryTrials(t, memFSFactory, trialCount(1000), []damage{damageCorrupt}, true, 1)
	if stats.Violations == 0 {
		t.Fatal("recovery with checksums disabled passed every check: the checker is blind")
	}
	for _, v := range violations {
		if !strings.Contains(v, "R2") {
			t.Errorf("unexpected kind of violation: %s", v)
			break
		}
	}
	t.Logf("planted bug caught in %d of %d trials that corrupted data (%d trials in all)", stats.Violations, corrupting, stats.Trials)
	// And the same seeds with the bug absent are clean.
	clean, cleanViolations, _ := runRecoveryTrials(t, memFSFactory, trialCount(1000), []damage{damageCorrupt}, false, 1)
	if clean.Violations != 0 {
		t.Fatalf("control run without the bug has violations: %v", cleanViolations[0])
	}
	writeRecoveryReport(t, "negative_control", map[string]any{
		"planted_bug":                "recovery skips CRC-32C validation (Config.TestSkipCRC)",
		"trials":                     stats.Trials,
		"trials_that_corrupted_data": corrupting,
		"trials_where_checker_fired": stats.Violations,
		"same_seeds_without_the_bug": map[string]int{"trials": clean.Trials, "violations": clean.Violations},
	})
}

// writeRecoveryReport merges one section into the JSON report named by
// HEARTWOOD_REPORT (scripts/report-storage.sh sets it). Without the variable the
// tests just run.
func writeRecoveryReport(t *testing.T, section string, v any) {
	path := os.Getenv("HEARTWOOD_REPORT")
	if path == "" {
		return
	}
	doc := map[string]any{}
	if raw, err := os.ReadFile(path); err == nil {
		json.Unmarshal(raw, &doc)
	}
	doc[section] = v
	meta := map[string]any{
		"date": time.Now().UTC().Format(time.RFC3339), "os": runtime.GOOS + "/" + runtime.GOARCH,
		"go": runtime.Version(), "cpus": runtime.NumCPU(),
		"git_commit": os.Getenv("HEARTWOOD_GIT_COMMIT"), "command": os.Getenv("HEARTWOOD_COMMAND"),
		"about": "Gate G3, storage recovery: random tail damage, then the four recovery checks (see internal/storage/recovery_test.go).",
	}
	doc["meta"] = meta
	out, _ := json.MarshalIndent(doc, "", "  ")
	if err := os.WriteFile(path, append(out, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}
