package sim

import (
	"strings"
	"testing"
)

func report(t *testing.T, r Result) {
	t.Helper()
	t.Logf("%s seed %d: converged=%v events=%d ops=%d (produce %d, records %d, unknown %d, commits %d, reads %d, fetches %d) faults=%d (crashes %d, partitions %d, dropped %d, dup %d, slow %d) elections=%d truncations=%d final records=%d virtual=%dms",
		r.Profile, r.Seed, r.Converged, r.Stats.Events, r.Stats.Ops(), r.Stats.ProduceAcked, r.Stats.RecordsAcked, r.Stats.ProduceUnknown,
		r.Stats.CommitsAcked, r.Stats.OffsetFetches, r.Stats.Fetches, r.Stats.Faults(), r.Stats.Crashes, r.Stats.Partitions,
		r.Stats.Dropped, r.Stats.Duplicated, r.Stats.SlowDisks, r.Stats.Elections, r.Stats.Truncations, r.Stats.FinalRecords, r.Stats.VirtualMs)
	if len(r.Violations) > 0 {
		t.Errorf("%s seed %d:\n  %s", r.Profile, r.Seed, strings.Join(r.Violations, "\n  "))
	}
}

func TestCalmClusterWorks(t *testing.T) {
	for seed := uint64(1); seed <= 3; seed++ {
		r := Run(Calm, seed, nil)
		report(t, r)
		if r.Stats.ProduceAcked < 50 || r.Stats.CommitsAcked < 20 || r.Stats.FinalRecords < 50 {
			t.Errorf("seed %d: a healthy cluster did almost no work", seed)
		}
	}
}

func TestFaultProfilesSmoke(t *testing.T) {
	for _, prof := range Profiles {
		for seed := uint64(1); seed <= 10; seed++ {
			report(t, Run(prof, seed, nil))
		}
	}
}
