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
	PartitionMeanMs: 400, PartitionMaxMs: 600, DropPct: 4, DupPct: 4, MaxDelayMs: 40}

// Everything is a five-node cluster under all of it at once, plus slow disks and
// clocks that stall (a node whose clock stood still while it was cut off is how a
// deposed leader comes to believe it still leads; no invariant may depend on that).
var Everything = Profile{Name: "everything-5", Nodes: 5, RunMs: 8000, Partitions: 2, Producers: 6, Committers: 3,
	CrashMeanMs: 700, DownMaxMs: 900, MaxDown: 3, Torn: true,
	PartitionMeanMs: 900, PartitionMaxMs: 1200, DropPct: 3, DupPct: 3, MaxDelayMs: 30,
	SlowMeanMs: 1200, SlowMaxMs: 400, StallMeanMs: 1000, StallMaxMs: 1500}

// Clocks is a three-node cluster whose nodes are cut off from each other often and
// whose clocks stall for long stretches. Raft's safety never depends on a clock, but
// two of this broker's conveniences do (a leader stepping down when it has not heard
// from a quorum, a follower refusing to vote while it hears a leader), and a stalled
// clock is what stops them from hiding a stale leader. This is the profile in which
// a deposed coordinator is most likely to be asked for a committed offset.
var Clocks = Profile{Name: "clocks-3", Nodes: 3, RunMs: 8000, Partitions: 2, Producers: 3, Committers: 4,
	PartitionMeanMs: 300, PartitionMaxMs: 800, MaxDelayMs: 15, StallMeanMs: 400, StallMaxMs: 2000}

// Profiles are the profiles a campaign runs.
var Profiles = []Profile{Crashes, Network, Everything, Clocks}
