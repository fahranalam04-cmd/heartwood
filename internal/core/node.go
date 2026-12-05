package core

import (
	"container/heap"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/fahranalam04-cmd/heartwood/internal/storage"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// FsyncPolicy says when appended data is made durable and what an
// acknowledgement therefore promises (DESIGN.md 2.4).
type FsyncPolicy int

const (
	// FsyncAlways syncs at the end of every batch of events, before anything
	// appended in that batch is acknowledged. One sync covers every append in the
	// batch: group commit.
	FsyncAlways FsyncPolicy = iota
	// FsyncInterval syncs on a timer. Acknowledgements do not wait for it, so a
	// crash can lose acknowledged records on this node. This is Kafka's default
	// behaviour.
	FsyncInterval
	// FsyncNever leaves syncing to the operating system (segments are still
	// synced when they are sealed).
	FsyncNever
)

// Config configures a Node.
type Config struct {
	NodeID          int32
	AdvertisedHost  string
	AdvertisedPort  int32
	Fsync           FsyncPolicy
	FsyncIntervalMs int64
	// Log holds the defaults for every topic's log; topic configs override them.
	Log               storage.Config
	DefaultPartitions int32
	MaxMessageBytes   int   // largest record batch accepted by Produce
	RetentionCheckMs  int64 // how often retention and offsets compaction run
	// Consumer groups.
	OffsetsPartitions            int32 // partitions of __consumer_offsets, fixed when it is first created
	GroupInitialRebalanceDelayMs int64 // how long a new group waits for more members before its first assignment
	GroupMinSessionMs            int64
	GroupMaxSessionMs            int64
	Seed                         uint64
	// Peers lists every node of the cluster, this one included. Empty (or just
	// this node) means a single-node broker. Every node is a voter of every Raft
	// group, and the list cannot change while the cluster has data.
	Peers []Peer
	// ElectionTimeoutMs is the base election timeout; each timeout is drawn between
	// one and two times this. HeartbeatMs is how often a leader contacts followers.
	ElectionTimeoutMs int64
	HeartbeatMs       int64
	// MaxAppendBytes bounds the record batches in one replication message (at
	// least one batch is always sent).
	MaxAppendBytes int
	// Logf receives diagnostics. It must not feed anything back into the node.
	Logf func(format string, args ...any)
	// OnLeader, if set, is told each time this node becomes the leader of a Raft
	// group (the metadata group has partition -1). Like Logf it only observes; the
	// simulator's checker uses it to see that no term ever has two leaders.
	OnLeader func(topicID [16]byte, partition int32, term int32)

	// TestPlantMapOrder plants a determinism bug: Metadata lists all topics by
	// ranging over a map. It exists only so the determinism test can show it
	// notices (every checker needs a negative control). Nothing else sets it.
	TestPlantMapOrder bool
	// TestPlantNoDedup plants a correctness bug: a retried idempotent batch is
	// appended again instead of being recognised. It is the negative control of
	// the exactly-once checks (and one of the planted bugs gate G3 asks for).
	TestPlantNoDedup bool
	// The replication bugs of gate G3 (docs/DESIGN.md 9), each of which the
	// simulator's checker must catch:
	// TestPlantAckBeforeQuorum answers acks=all once the batch is durable on the
	// leader alone.
	TestPlantAckBeforeQuorum bool
	// TestPlantAckBeforeSync makes a follower acknowledge entries without syncing them.
	TestPlantAckBeforeSync bool
	// TestPlantNoTermCheck removes the term comparison from replication: a node
	// accepts AppendEntries from a leader of an older term, and a leader goes on
	// counting acknowledgements after a newer term has begun.
	TestPlantNoTermCheck bool
	// TestPlantCommitOldTerm counts a quorum's match as committed before the
	// leader's own marker is part of it.
	TestPlantCommitOldTerm bool
	// TestPlantVoteAnyLog grants votes without comparing last positions.
	TestPlantVoteAnyLog bool
	// TestPlantNoReadBarrier answers OffsetFetch from the coordinator's memory
	// without confirming it is still the leader.
	TestPlantNoReadBarrier bool
}

// DefaultConfig returns the defaults the real server starts from.
func DefaultConfig() Config {
	return Config{
		NodeID:            1,
		AdvertisedHost:    "127.0.0.1",
		AdvertisedPort:    9092,
		Fsync:             FsyncAlways,
		FsyncIntervalMs:   1000,
		Log:               storage.DefaultConfig(),
		DefaultPartitions: 1,
		MaxMessageBytes:   1048588, // Kafka's default max.message.bytes
		RetentionCheckMs:  300_000,
		// Kafka's defaults, except the partition count (Kafka: 50), which here costs
		// a directory and an fsync per partition at every start.
		OffsetsPartitions:            8,
		GroupInitialRebalanceDelayMs: 3000,
		GroupMinSessionMs:            6000,
		GroupMaxSessionMs:            1_800_000,
		ElectionTimeoutMs:            1000,
		HeartbeatMs:                  100,
	}
}

// Node is one broker's entire decision-making state.
type Node struct {
	cfg       Config
	fs        storage.FS
	rnd       *Rand
	now       Time
	started   bool
	clusterID string
	boots     uint64  // how many times this node has started: its incarnation
	voters    []int32 // every node's id, sorted; the voters of every group
	quorum    int

	meta     metadata
	metaPart *partition

	out    []Output
	dirty  []*partition // appended to since the last EndBatch, in first-touch order
	timers timerHeap
	seq    uint64
	conns  map[ConnID][]*pendingOp // the requests each connection has parked, oldest first
	pids   pidAllocator
	coord  coordinator

	Stats Stats
	// Failures lists every partition this node has declared failed, with the
	// reason. Tests and the simulator read it: a node refusing to do something
	// unsafe (truncating below its high watermark) shows up here.
	Failures []string
}

// Stats are counters for tests, logs and (M5) metrics. They never influence behaviour.
type Stats struct {
	Requests, Responses    uint64
	BatchesReplicated      uint64 // batches appended as a follower
	Truncations            uint64 // conflicting suffixes removed as a follower
	BatchesAppended        uint64
	BytesAppended          uint64
	Syncs                  uint64
	FetchesParked          uint64
	SegmentsRetentionFreed uint64
}

// New creates a node over a disk. Nothing is read or written until Start.
func New(cfg Config, fs storage.FS) *Node {
	n := &Node{cfg: cfg, fs: fs, rnd: NewRand(cfg.Seed), conns: map[ConnID][]*pendingOp{}}
	for _, p := range cfg.Peers {
		n.voters = append(n.voters, p.ID)
	}
	if len(n.voters) == 0 {
		n.voters = []int32{cfg.NodeID}
	}
	sort.Slice(n.voters, func(i, j int) bool { return n.voters[i] < n.voters[j] })
	n.quorum = len(n.voters)/2 + 1
	if n.cfg.ElectionTimeoutMs <= 0 {
		n.cfg.ElectionTimeoutMs = 1000
	}
	if n.cfg.HeartbeatMs <= 0 {
		n.cfg.HeartbeatMs = 100
	}
	if n.cfg.MaxAppendBytes <= 0 {
		n.cfg.MaxAppendBytes = 1 << 20
	}
	return n
}

// peerAddr returns the client-facing address of a node of the cluster.
func (n *Node) peerAddr(id int32) (string, int32, bool) {
	if id == n.cfg.NodeID && len(n.cfg.Peers) == 0 {
		return n.cfg.AdvertisedHost, n.cfg.AdvertisedPort, true
	}
	for _, p := range n.cfg.Peers {
		if p.ID == id {
			return p.Host, p.Port, true
		}
	}
	return "", -1, false
}

func (n *Node) logf(format string, args ...any) {
	if n.cfg.Logf != nil {
		n.cfg.Logf(format, args...)
	}
}

// ClusterID returns the cluster id (valid after Start).
func (n *Node) ClusterID() string { return n.clusterID }

const nodeFile = "node"

// Start recovers the node from its disk: the node identity, the metadata log, and
// every partition log of every topic the metadata says exists. It must be called
// once, before any event.
func (n *Node) Start(now Time) error {
	n.now = now
	if err := n.fs.MkdirAll("topics"); err != nil {
		return err
	}
	if err := n.fs.SyncDir(""); err != nil {
		return err
	}
	raw, err := storage.ReadFile(n.fs, nodeFile)
	if err != nil {
		return err
	}
	boots := uint64(0)
	if raw != nil {
		// The cluster id is not here: it is a record in the metadata log, so that
		// every node of a cluster learns the same one (DESIGN.md 6.5).
		for _, line := range strings.Split(string(raw), "\n") {
			k, v, _ := strings.Cut(line, "=")
			switch k {
			case "node_id":
				if v != fmt.Sprint(n.cfg.NodeID) {
					return fmt.Errorf("data directory belongs to node %s, not node %d", v, n.cfg.NodeID)
				}
			case "boots":
				boots, _ = strconv.ParseUint(v, 10, 64)
			}
		}
		if boots == 0 {
			return fmt.Errorf("data directory has a damaged %q file", nodeFile)
		}
	}
	if len(n.voters) > 1 {
		found := false
		for _, v := range n.voters {
			found = found || v == n.cfg.NodeID
		}
		if !found {
			return fmt.Errorf("node %d is not in its own cluster list %v", n.cfg.NodeID, n.voters)
		}
	}
	// Each start is a new incarnation with its own random stream. Seeding from the
	// configured seed alone would replay the same stream after every restart, and
	// with it the same "random" topic ids. The boot count is made durable before
	// the stream is used.
	boots++
	n.boots = boots
	text := fmt.Sprintf("heartwood-node 2\nnode_id=%d\nboots=%d\n", n.cfg.NodeID, boots)
	if err := storage.WriteFileAtomic(n.fs, "", nodeFile, []byte(text)); err != nil {
		return err
	}
	n.rnd = NewRand(n.cfg.Seed ^ (boots * 0x9e3779b97f4a7c15))
	if err := n.startMetadata(); err != nil {
		return err
	}
	n.schedule(n.cfg.RetentionCheckMs*Millisecond, n.runRetention)
	if n.cfg.Fsync == FsyncInterval {
		n.schedule(n.cfg.FsyncIntervalMs*Millisecond, n.runIntervalSync)
	}
	if len(n.voters) > 1 {
		n.schedule(n.cfg.HeartbeatMs*Millisecond, n.runHeartbeats)
	}
	n.started = true
	// Whatever start-up itself proposed (a single node naming its cluster) is
	// committed before the first event.
	n.EndBatch(now)
	return nil
}

// Handle processes one event at the given time. Effects on other parties are
// buffered as outputs; appended data becomes durable, and what waits on that is
// completed, in EndBatch.
func (n *Node) Handle(now Time, ev Event) {
	n.now = now
	n.fireTimers()
	switch e := ev.(type) {
	case *Request:
		n.Stats.Requests++
		n.dispatch(e)
	case ConnClosed:
		for _, op := range n.conns[e.Conn] {
			op.cancel()
		}
		delete(n.conns, e.Conn)
	case *PeerMessage:
		n.handlePeer(e)
	case Tick:
	}
}

// EndBatch is the group-commit point (DESIGN.md 2.4). The host calls it after
// handling every event that was ready. Each log appended to since the last call is
// synced once (under FsyncAlways), high watermarks advance, and the produce and
// fetch requests waiting on that are answered.
func (n *Node) EndBatch(now Time) {
	n.now = now
	// Committing the metadata log can create or delete partitions but never
	// appends to one, so the list cannot grow under this loop.
	for i := 0; i < len(n.dirty); i++ {
		n.dirty[i].commit()
	}
	n.dirty = n.dirty[:0]
}

// TakeOutputs returns the outputs produced since the last call.
func (n *Node) TakeOutputs() []Output {
	out := n.out
	n.out = nil
	return out
}

// NextDeadline returns the Mono time at which the node next needs an event (a
// Tick will do), and false if nothing is scheduled.
func (n *Node) NextDeadline() (int64, bool) {
	for len(n.timers) > 0 && n.timers[0].cancelled {
		heap.Pop(&n.timers)
	}
	if len(n.timers) == 0 {
		return 0, false
	}
	return n.timers[0].at, true
}

// Shutdown closes every log cleanly, so the next Start needs no recovery scan.
func (n *Node) Shutdown() error {
	var first error
	for _, p := range n.allPartitions() {
		if p.log != nil && !p.deleted {
			if err := p.log.Close(); err != nil && first == nil {
				first = err
			}
		}
	}
	return first
}

// Abandon drops every file handle without syncing, as a crash would. Tests and
// the simulator call it before starting a new Node on the same disk.
func (n *Node) Abandon() {
	for _, p := range n.allPartitions() {
		if p.log != nil && !p.deleted {
			p.log.Abandon()
		}
	}
}

// allPartitions lists the metadata partition and every topic partition, in a
// fixed order (topic creation order, then partition index).
func (n *Node) allPartitions() []*partition {
	var out []*partition
	if n.metaPart != nil {
		out = append(out, n.metaPart)
	}
	for _, t := range n.meta.topics {
		out = append(out, t.parts...)
	}
	return out
}

// reply queues a response to a request.
func (n *Node) reply(req *Request, body kmsg.Message) {
	n.Stats.Responses++
	n.out = append(n.out, Output{Conn: req.Conn, Kind: Respond, Key: req.Key, Version: req.Version,
		CorrelationID: req.CorrelationID, Body: body})
}

// release tells the host a request is finished without a response.
func (n *Node) release(req *Request) {
	n.out = append(n.out, Output{Conn: req.Conn, Kind: Release, Key: req.Key, Version: req.Version,
		CorrelationID: req.CorrelationID})
}

// ---------------------------------------------------------------- timers

// timer is a scheduled callback. Timers fire in (time, creation order), so two
// timers due at the same instant always fire in the same order.
type timer struct {
	at        int64
	seq       uint64
	fire      func()
	cancelled bool
}

type timerHeap []*timer

func (h timerHeap) Len() int { return len(h) }
func (h timerHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h timerHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *timerHeap) Push(x any)   { *h = append(*h, x.(*timer)) }
func (h *timerHeap) Pop() any {
	old := *h
	t := old[len(old)-1]
	*h = old[:len(old)-1]
	return t
}

// schedule arranges for fire to run once `after` Mono units from now.
func (n *Node) schedule(after int64, fire func()) *timer {
	n.seq++
	t := &timer{at: n.now.Mono + after, seq: n.seq, fire: fire}
	heap.Push(&n.timers, t)
	return t
}

func (n *Node) fireTimers() {
	for len(n.timers) > 0 && (n.timers[0].cancelled || n.timers[0].at <= n.now.Mono) {
		t := heap.Pop(&n.timers).(*timer)
		if !t.cancelled {
			t.fire()
		}
	}
}

func (n *Node) runRetention() {
	for _, p := range n.allPartitions() {
		if p.topic == nil || p.failed || p.deleted {
			continue
		}
		removed, err := p.log.Retain(n.now.Wall, p.hw)
		if err != nil {
			p.fail(err)
			continue
		}
		if removed > 0 {
			n.Stats.SegmentsRetentionFreed += uint64(removed)
			n.logf("retention removed %d segment(s) of %s-%d; log now starts at %d", removed, p.topic.name, p.index, p.log.Start())
		}
	}
	n.compactOffsets()
	n.schedule(n.cfg.RetentionCheckMs*Millisecond, n.runRetention)
}

func (n *Node) runIntervalSync() {
	for _, p := range n.allPartitions() {
		if !p.failed && !p.deleted && p.log.Synced() < p.log.End() {
			if err := p.log.Sync(); err != nil {
				p.fail(err)
			}
			n.Stats.Syncs++
		}
	}
	n.schedule(n.cfg.FsyncIntervalMs*Millisecond, n.runIntervalSync)
}
