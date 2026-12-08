package sim

import "github.com/fahranalam04-cmd/heartwood/internal/core"

// Plant is a planted bug of gate G3: a test-only flag on the core that the checker
// must catch. The table lives outside the tests so the browser build can offer it.
type Plant struct {
	Name, What string
	Set        func(*core.Config)
}

// Plants are the planted bugs the campaign's negative control runs.
var Plants = []Plant{
	{"ack-before-quorum", "acks=all is answered when the batch is durable on the leader alone", func(c *core.Config) { c.TestPlantAckBeforeQuorum = true }},
	{"ack-before-sync", "a follower acknowledges entries without syncing them", func(c *core.Config) { c.TestPlantAckBeforeSync = true }},
	{"no-term-check", "a node accepts AppendEntries from a leader of an older term", func(c *core.Config) { c.TestPlantNoTermCheck = true }},
	{"no-dedup", "a retried idempotent batch is appended again", func(c *core.Config) { c.TestPlantNoDedup = true }},
	{"commit-old-term", "a leader counts a quorum's match as committed before its own marker is part of it", func(c *core.Config) { c.TestPlantCommitOldTerm = true }},
	{"vote-any-log", "a vote is granted without comparing last positions", func(c *core.Config) { c.TestPlantVoteAnyLog = true }},
	{"no-read-barrier", "OffsetFetch is answered without confirming the coordinator still leads", func(c *core.Config) { c.TestPlantNoReadBarrier = true }},
}

// MapOrderPlant is the negative control of the determinism check: Metadata lists
// topics by ranging over a map, so two runs of one seed can differ.
var MapOrderPlant = Plant{"map-order", "Metadata lists topics by ranging over a map, so runs of one seed can differ",
	func(c *core.Config) { c.TestPlantMapOrder = true }}

// PlantByName finds a planted bug, MapOrderPlant included.
func PlantByName(name string) (Plant, bool) {
	for _, p := range Plants {
		if p.Name == name {
			return p, true
		}
	}
	if name == MapOrderPlant.Name {
		return MapOrderPlant, true
	}
	return Plant{}, false
}
