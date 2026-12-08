package sim

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

// TestDebugSeed reproduces one run with the nodes' and clients' logs, for looking
// into a seed the campaign reported. HEARTWOOD_SIM_DEBUG_SEED names the seed,
// HEARTWOOD_SIM_DEBUG_PROFILE the profile (a prefix of its name; default the
// five-node one), and HEARTWOOD_SIM_DEBUG_GREP a "|"-separated list of strings: log
// lines containing any of them are printed, up to the first violation. Run with -v.
func TestDebugSeed(t *testing.T) {
	if os.Getenv("HEARTWOOD_SIM_DEBUG_SEED") == "" {
		t.Skip()
	}
	prof := Everything
	for _, p := range Profiles {
		if want := os.Getenv("HEARTWOOD_SIM_DEBUG_PROFILE"); want != "" && strings.HasPrefix(p.Name, want) {
			prof = p
		}
	}
	w := NewWorld(prof, uint64(envInt("HEARTWOOD_SIM_DEBUG_SEED", 1)), nil)
	w.Debug = true
	w.RunToEnd()
	fmt.Println(strings.Join(w.res.Violations, "\n"))
	filter := strings.Split(os.Getenv("HEARTWOOD_SIM_DEBUG_GREP"), "|")
	logs := w.Logs()
	at := -1
	for i, l := range logs {
		if strings.Contains(l, "VIOLATION") {
			at = i
			break
		}
	}
	shown := 0
	for i, l := range logs {
		if at >= 0 && i > at {
			break
		}
		for _, f := range filter {
			if f != "" && strings.Contains(l, f) {
				fmt.Println(l)
				shown++
				break
			}
		}
	}
	fmt.Println("lines:", shown)
}

// Seeds the campaign once failed on, kept as regression tests, each labelled with
// what it exposed (docs/BUILD_NOTES.md, entries 19 and 21):
//
//   - broker: three real broker bugs, found by the first campaign with stalled clocks.
//     A leader deposed without noticing (its clock standing still) answered from its own
//     stale log: it told a reader OFFSET_OUT_OF_RANGE (clocks-3 seed 9119) and an
//     idempotent producer OUT_OF_ORDER_SEQUENCE_NUMBER (seeds 9300 and 9851), true of
//     its log and false of the partition. Fixed in af00e5e: both verdicts wait for a
//     quorum to confirm the leadership. With that fix reverted these three seeds fail
//     again (checked at af00e5e) and the others do not.
//   - simulator: six seeds where the simulator, not the broker, was wrong: overlapping
//     slow-disk pauses (four, fixed in af00e5e) and a newer event taken while a paused
//     node's inbox was handed over (two, d66af2f) delivered two requests in the opposite
//     order to their arrival, which no real process does to its inbox.
//   - admin client: seed 6256 "did not converge" because the simulated admin client gave
//     up when the fault phase ended; a real admin tool retries (entry 19).
//
// So the "nine seeds" of entry 21 are the three broker and six simulator ones; with
// entry 19's seed there are ten.
func TestSeedsThatOnceFailed(t *testing.T) {
	for _, c := range []struct {
		prof     Profile
		seed     uint64
		exposed  string
		evidence string
	}{
		{Clocks, 9119, "broker", "OFFSET_OUT_OF_RANGE from a deposed leader"},
		{Clocks, 9300, "broker", "OUT_OF_ORDER_SEQUENCE_NUMBER from a deposed leader"},
		{Clocks, 9851, "broker", "OUT_OF_ORDER_SEQUENCE_NUMBER from a deposed leader"},
		{Everything, 602, "simulator", "inbox reordered by overlapping slow-disk pauses"},
		{Everything, 4512, "simulator", "inbox reordered by overlapping slow-disk pauses"},
		{Everything, 4760, "simulator", "inbox reordered by overlapping slow-disk pauses"},
		{Everything, 6917, "simulator", "inbox reordered by overlapping slow-disk pauses"},
		{Everything, 5012, "simulator", "newer event taken while a paused inbox was handed over"},
		{Everything, 6654, "simulator", "newer event taken while a paused inbox was handed over"},
		{Everything, 6256, "admin client", "the simulated admin gave up when the fault phase ended"},
	} {
		if r := Run(c.prof, c.seed, nil); len(r.Violations) > 0 {
			t.Errorf("%s seed %d (once exposed a %s fault: %s): %s", c.prof.Name, c.seed, c.exposed, c.evidence, strings.Join(r.Violations, "; "))
		}
	}
}
