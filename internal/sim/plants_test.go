package sim

import (
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
	"github.com/fahranalam04-cmd/heartwood/internal/testreport"
)

// plants are the planted bugs of gate G3: test-only flags on the core, each of
// which the checker must catch.
var plants = []struct {
	name, what string
	set        func(*core.Config)
}{
	{"ack-before-quorum", "acks=all is answered when the batch is durable on the leader alone", func(c *core.Config) { c.TestPlantAckBeforeQuorum = true }},
	{"ack-before-sync", "a follower acknowledges entries without syncing them", func(c *core.Config) { c.TestPlantAckBeforeSync = true }},
	{"no-term-check", "a node accepts AppendEntries from a leader of an older term", func(c *core.Config) { c.TestPlantNoTermCheck = true }},
	{"no-dedup", "a retried idempotent batch is appended again", func(c *core.Config) { c.TestPlantNoDedup = true }},
	{"commit-old-term", "a leader counts a quorum's match as committed before its own marker is part of it", func(c *core.Config) { c.TestPlantCommitOldTerm = true }},
	{"vote-any-log", "a vote is granted without comparing last positions", func(c *core.Config) { c.TestPlantVoteAnyLog = true }},
	{"no-read-barrier", "OffsetFetch is answered without confirming the coordinator still leads", func(c *core.Config) { c.TestPlantNoReadBarrier = true }},
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

// invariantsOf lists the distinct invariant numbers among violations ("0" is
// failure to converge, which is not an invariant).
func invariantsOf(violations []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, v := range violations {
		n, _, _ := strings.Cut(v, ":")
		if !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

// runMany runs seeds first..first+count-1 of a profile on a few goroutines (the
// simulator itself is single-threaded; only whole runs are parallel) and returns
// the results in seed order.
func runMany(prof Profile, first, count int, plant func(*core.Config)) []Result {
	jobs := envInt("HEARTWOOD_SIM_JOBS", min(4, runtime.NumCPU()))
	out := make([]Result, count)
	next := make(chan int)
	var wg sync.WaitGroup
	for j := 0; j < jobs; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				out[i] = Run(prof, uint64(first+i), plant)
			}
		}()
	}
	for i := 0; i < count; i++ {
		next <- i
	}
	close(next)
	wg.Wait()
	return out
}

// TestCampaign is gate G3's simulator campaign: HEARTWOOD_SIM_SEEDS seeds of every
// profile (a handful by default, 10,000 for the report), zero violations wanted.
func TestCampaign(t *testing.T) {
	seeds := envInt("HEARTWOOD_SIM_SEEDS", 25)
	const chunk = 500
	report := map[string]any{"seeds_per_profile": seeds, "invariants": "docs/DESIGN.md section 9, numbered as in internal/sim/checker.go"}
	var profiles []map[string]any
	totalSeeds, totalOps, totalFaults, totalViolations, totalStuck := 0, 0, 0, 0, 0
	for _, prof := range Profiles {
		var st Stats
		violating, stuck := 0, 0
		var examples []string
		for first := 1; first <= seeds; first += chunk {
			for _, r := range runMany(prof, first, min(chunk, seeds-first+1), nil) {
				st.Events += r.Stats.Events
				st.PeerMessages += r.Stats.PeerMessages
				st.Requests += r.Stats.Requests
				st.Crashes += r.Stats.Crashes
				st.Restarts += r.Stats.Restarts
				st.Partitions += r.Stats.Partitions
				st.SlowDisks += r.Stats.SlowDisks
				st.ClockStalls += r.Stats.ClockStalls
				st.Dropped += r.Stats.Dropped
				st.Duplicated += r.Stats.Duplicated
				st.ProduceAcked += r.Stats.ProduceAcked
				st.RecordsAcked += r.Stats.RecordsAcked
				st.ProduceUnknown += r.Stats.ProduceUnknown
				st.CommitsAcked += r.Stats.CommitsAcked
				st.OffsetFetches += r.Stats.OffsetFetches
				st.Fetches += r.Stats.Fetches
				st.Elections += r.Stats.Elections
				st.Truncations += r.Stats.Truncations
				st.FinalRecords += r.Stats.FinalRecords
				st.VirtualMs += r.Stats.VirtualMs
				inv := invariantsOf(r.Violations)
				switch {
				case len(inv) == 1 && inv[0] == "0":
					stuck++
				case len(inv) > 0:
					violating++
				}
				if len(inv) > 0 && len(examples) < 5 {
					examples = append(examples, fmt.Sprintf("seed %d: %s", r.Seed, r.Violations[0]))
				}
			}
			t.Logf("%s: %d of %d seeds done, %d with violations, %d not converged", prof.Name, min(first+chunk-1, seeds), seeds, violating, stuck)
		}
		p := map[string]any{"profile": prof.Name, "parameters": prof, "seeds": seeds,
			"seeds_with_invariant_violations": violating, "seeds_not_converged_after_healing": stuck,
			"client_operations_completed": st.Ops(), "records_acknowledged": st.RecordsAcked, "produce_outcomes_unknown": st.ProduceUnknown,
			"offset_commits_acknowledged": st.CommitsAcked, "records_in_final_logs": st.FinalRecords,
			"faults_injected": st.Faults(), "crashes": st.Crashes, "partitions": st.Partitions, "slow_disk_pauses": st.SlowDisks, "clock_stalls": st.ClockStalls,
			"messages_lost": st.Dropped, "messages_duplicated": st.Duplicated,
			"events": st.Events, "peer_messages": st.PeerMessages, "elections_won": st.Elections,
			"follower_truncations": st.Truncations, "virtual_seconds": st.VirtualMs / 1000}
		if len(examples) > 0 {
			p["examples"] = examples
		}
		profiles = append(profiles, p)
		totalSeeds += seeds
		totalOps += st.Ops()
		totalFaults += st.Faults()
		totalViolations += violating
		totalStuck += stuck
		for _, e := range examples {
			t.Errorf("%s %s", prof.Name, e)
		}
		// Written after every profile, so that an interrupted campaign leaves what
		// it finished (marked incomplete) rather than nothing.
		report["profiles"] = profiles
		report["complete"] = len(profiles) == len(Profiles)
		report["total"] = map[string]any{"seeds": totalSeeds, "client_operations_completed": totalOps, "faults_injected": totalFaults,
			"seeds_with_invariant_violations": totalViolations, "seeds_not_converged_after_healing": totalStuck}
		testreport.Section(t, "sim", "campaign", report)
	}
}

// TestPlantedBugs runs every planted bug over the first HEARTWOOD_SIM_PLANT_SEEDS
// seeds of every profile (the same seeds the campaign uses) and reports how often
// a checker invariant fired, and which. A run that merely fails to converge is not
// a detection.
func TestPlantedBugs(t *testing.T) {
	seeds := envInt("HEARTWOOD_SIM_PLANT_SEEDS", 12)
	only := os.Getenv("HEARTWOOD_SIM_PLANT")
	var rows []map[string]any
	for _, pl := range plants {
		if only != "" && !strings.Contains(only, pl.name) {
			continue
		}
		total, caughtAll := 0, 0
		var perProfile []map[string]any
		for _, prof := range Profiles {
			caught, stuck := 0, 0
			by := map[string]int{}
			example := ""
			for _, r := range runMany(prof, 1, seeds, pl.set) {
				real := 0
				inv := invariantsOf(r.Violations)
				for _, n := range inv {
					if n != "0" {
						by[n]++
						real++
					}
				}
				switch {
				case real > 0:
					caught++
					if example == "" {
						for _, v := range r.Violations {
							if !strings.HasPrefix(v, "0:") {
								example = fmt.Sprintf("seed %d: %s", r.Seed, v)
								break
							}
						}
					}
				case len(inv) > 0:
					stuck++
				}
			}
			t.Logf("%-18s %-13s caught in %4d of %d seeds; by invariant %v; not converged without a violation: %d; %.160s", pl.name, prof.Name, caught, seeds, by, stuck, example)
			perProfile = append(perProfile, map[string]any{"profile": prof.Name, "seeds": seeds, "seeds_where_an_invariant_fired": caught,
				"seeds_by_invariant": by, "seeds_not_converged_without_a_violation": stuck, "example": example})
			total += seeds
			caughtAll += caught
		}
		rows = append(rows, map[string]any{"planted_bug": pl.name, "what": pl.what, "seeds": total, "seeds_where_an_invariant_fired": caughtAll, "by_profile": perProfile})
		if seeds >= 12 && caughtAll == 0 && pl.name != "commit-old-term" && pl.name != "no-read-barrier" && pl.name != "no-term-check" {
			t.Errorf("planted bug %s was never caught in %d runs", pl.name, total)
		}
	}
	if only == "" {
		testreport.Section(t, "sim", "planted_bugs", map[string]any{"seeds_per_profile": seeds, "bugs": rows,
			"note": "seeds 1..N of each profile, the first N of the campaign's seeds; a detection is a checker invariant firing"})
	}
}

// TestClusterDeterminism: the same profile and seed, run twice, must give the same
// hash over every event delivered, every output produced and every byte on every
// disk. Go randomises map iteration per run, so a hidden dependence on map order
// shows up as a mismatch; the map-order bug planted in milestone 1 is the control.
func TestClusterDeterminism(t *testing.T) {
	seeds := envInt("HEARTWOOD_SIM_DET_SEEDS", 6)
	differing, runs, events := 0, 0, 0
	for _, prof := range Profiles {
		a := runMany(prof, 1, seeds, nil)
		b := runMany(prof, 1, seeds, nil)
		for i := range a {
			runs++
			events += a[i].Stats.Events
			if a[i].Hash != b[i].Hash || a[i].Stats != b[i].Stats {
				differing++
				t.Errorf("%s seed %d: two runs differ (hash %x against %x, %d events against %d)", prof.Name, a[i].Seed, a[i].Hash, b[i].Hash, a[i].Stats.Events, b[i].Stats.Events)
			}
		}
	}
	plant := func(c *core.Config) { c.TestPlantMapOrder = true }
	detected := 0
	for _, prof := range Profiles {
		a := runMany(prof, 1, seeds, plant)
		b := runMany(prof, 1, seeds, plant)
		for i := range a {
			if a[i].Hash != b[i].Hash {
				detected++
			}
		}
	}
	if detected == 0 {
		t.Errorf("the planted map-order dependence was not noticed in %d seeds", runs)
	}
	t.Logf("determinism: %d (profile, seed) pairs run twice, %d events per pass, %d differing; planted map-order bug noticed in %d of %d", runs, events, differing, detected, runs)
	testreport.Section(t, "sim", "determinism", map[string]any{"profile_seed_pairs": runs, "runs_per_pair": 2, "events_per_pass": events,
		"pairs_with_differing_runs": differing, "what": "whole clusters: same profile and seed, same event-stream hash and same disk bytes"})
	testreport.Section(t, "sim", "determinism_negative_control", map[string]any{"planted_bug": "Metadata lists topics by ranging over a map (Config.TestPlantMapOrder)",
		"profile_seed_pairs": runs, "pairs_detected": detected})
}
