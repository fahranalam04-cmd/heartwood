package sim

// The cluster profiles of gate G3 (docs/DESIGN.md 9). Their parameters are printed
// into the campaign report, so a number in the README can be traced to them.

// Calm is a healthy three-node cluster: no faults at all. It is the baseline the
// tests use to tell "the simulator's clients do not work" from "a fault broke something".
var Calm = Profile{Name: "calm-3", Nodes: 3, RunMs: 4000, Partitions: 2, Producers: 4, Committers: 2, MaxDelayMs: 5}

// Crashes is a three-node cluster whose nodes crash and restart, any number at a
// time, losing or tearing whatever was not synced.
var Crashes = Profile{Name: "crashes-3", Nodes: 3, RunMs: 8000, Partitions: 2, Producers: 6, Committers: 3,
	CrashMeanMs: 500, DownMaxMs: 900, MaxDown: 3, Torn: true, MaxDelayMs: 10}

// Network is a three-node cluster on a network that partitions (both ways and one
// way), and loses, duplicates, delays and reorders messages.
var Network = Profile{Name: "network-3", Nodes: 3, RunMs: 8000, Partitions: 2, Producers: 6, Committers: 3,
	PartitionMeanMs: 700, PartitionMaxMs: 1200, DropPct: 4, DupPct: 4, MaxDelayMs: 40}

// Everything is a five-node cluster under all of it at once, plus slow disks.
var Everything = Profile{Name: "everything-5", Nodes: 5, RunMs: 8000, Partitions: 2, Producers: 6, Committers: 3,
	CrashMeanMs: 700, DownMaxMs: 900, MaxDown: 3, Torn: true,
	PartitionMeanMs: 900, PartitionMaxMs: 1200, DropPct: 3, DupPct: 3, MaxDelayMs: 30,
	SlowMeanMs: 1200, SlowMaxMs: 400}

// Profiles are the profiles a campaign runs.
var Profiles = []Profile{Crashes, Network, Everything}
