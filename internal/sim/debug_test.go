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

// Seeds the campaign once failed on, kept as regression tests. With clocks that
// stall, a leader deposed without noticing used to tell a reader that its offset
// was beyond the end of the log, and an idempotent producer that its sequence
// numbers were out of order: both true of its own stale log and false of the
// partition (docs/BUILD_NOTES.md, entries 19 and 21).
func TestSeedsThatOnceFailed(t *testing.T) {
	for _, c := range []struct {
		prof Profile
		seed uint64
	}{{Clocks, 9119}, {Clocks, 9300}, {Clocks, 9851}, {Everything, 602}, {Everything, 4512}, {Everything, 4760}, {Everything, 6917}, {Everything, 6256},
		{Everything, 5012}, {Everything, 6654}} {
		if r := Run(c.prof, c.seed, nil); len(r.Violations) > 0 {
			t.Errorf("%s seed %d: %s", c.prof.Name, c.seed, strings.Join(r.Violations, "; "))
		}
	}
}
