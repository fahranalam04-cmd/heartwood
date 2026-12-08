// Package sim is Heartwood's deterministic cluster simulator (docs/DESIGN.md 9).
//
// It owns N broker cores, N simulated disks, a virtual clock and one seeded
// generator. Every message between nodes, every client request and every timer is
// an event in one queue ordered by (virtual time, sequence number); faults (crashes
// with lost or torn unsynced writes, restarts, partitions, message loss,
// duplication, delay and reordering, slow disks) are drawn from the seed. Simulated
// clients issue the same request values the real server decodes, and a checker
// judges what they saw.
//
// A run is a pure function of (profile, seed). The package is held to the same
// rules as the core by internal/detlint: no goroutines, no clock, no map-order
// dependence. Running many seeds in parallel is the business of the caller.
package sim

import (
	"container/heap"
	"fmt"
	"hash/fnv"
	"sort"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
	"github.com/fahranalam04-cmd/heartwood/internal/storage"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// Profile describes a cluster and what is done to it.
type Profile struct {
	Name       string
	Nodes      int
	RunMs      int64 // virtual length of the phase in which faults happen
	Partitions int32 // partitions of the one data topic
	Producers  int   // every third one is not idempotent and uses acks=1 or acks=all in turn
	Committers int
	// Mean virtual milliseconds between faults of each kind; 0 disables the kind.
	CrashMeanMs     int64
	DownMaxMs       int64 // a crashed node restarts within this long
	MaxDown         int   // how many nodes may be down at once
	Torn            bool  // a crash may leave garbage where an unsynced write was in flight
	PartitionMeanMs int64
	PartitionMaxMs  int64
	SlowMeanMs      int64
	SlowMaxMs       int64
	// A stalled clock: for a while one node's clock stands still (as a suspended
	// virtual machine's does) while it goes on handling what reaches it. Its timers
	// are then late by that much for good. Nothing about safety may depend on it.
	StallMeanMs     int64
	StallMaxMs      int64
	DropPct, DupPct int   // per cent of messages lost or delivered twice
	MaxDelayMs      int64 // each message is delayed between 1 ms and this
}

// Result is the outcome of one run.
type Result struct {
	Profile    string
	Seed       uint64
	Violations []string // each begins with the number of the invariant it breaks (DESIGN.md 9)
	Converged  bool     // after healing, every group had a leader and every replica caught up
	Hash       uint64   // over every event delivered, every output produced and every disk byte at the end
	Stats      Stats
}

// Stats counts what happened in a run.
type Stats struct {
	Events, PeerMessages, Requests             int
	Crashes, Restarts, Partitions, SlowDisks   int
	ClockStalls                                int
	Dropped, Duplicated                        int
	ProduceAcked, RecordsAcked, ProduceUnknown int
	CommitsAcked, OffsetFetches, Fetches       int
	Elections, Truncations                     int
	FinalRecords                               int
	VirtualMs                                  int64
}

// Ops is the number of client operations that completed with a definite answer.
func (s Stats) Ops() int { return s.ProduceAcked + s.CommitsAcked + s.OffsetFetches + s.Fetches }

// Faults is the number of faults injected.
func (s Stats) Faults() int {
	return s.Crashes + s.Partitions + s.SlowDisks + s.ClockStalls + s.Dropped + s.Duplicated
}

const (
	ms          = core.Millisecond
	dataTopic   = "sim-data"
	settleMaxMs = 20_000
)

type eventKind int8

const (
	evTick eventKind = iota
	evPeer
	evRequest
	evConnClosed
	evResponse
	evClient
	evFault
	evCheckpoint
	evWake
)

type event struct {
	at     int64
	seq    uint64
	kind   eventKind
	node   int // index of the node concerned
	inc    int // its incarnation when the event was scheduled (ticks)
	from   int32
	data   []byte        // an encoded peer message
	req    *core.Request // a client request
	conn   core.ConnID
	client int
	corr   int32
	body   kmsg.Message // a response
	token  int          // client timers: stale ones are ignored
	fault  int8
}

type eventHeap []*event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(*event)) }
func (h *eventHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	*h = old[:len(old)-1]
	return e
}

type simNode struct {
	id        int32
	fs        *storage.MemFS
	core      *core.Node
	up        bool
	inc       int
	tickAt    int64    // the tick currently scheduled; 0 if none
	busyUntil int64    // a slow disk: nothing is handled before this time
	inbox     []*event // what arrived meanwhile, in arrival order
	// The node's own clock: world time minus skew, standing still at frozenAt until
	// frozenUntil while a stall lasts.
	skew, frozenAt, frozenUntil int64
	// What the node has told its peers, for invariant 7.
	acked   map[string]pos
	sawTerm map[string]int32
	seed    uint64
}

type pos struct {
	offset int64
	epoch  int32
}

// World is one simulated cluster in the middle of a run.
type World struct {
	prof     Profile
	seed     uint64
	plant    func(*core.Config)
	rnd      *core.Rand
	now      int64
	queue    eventHeap
	seq      uint64
	nodes    []*simNode
	clients  []client
	nextConn core.ConnID
	nextCorr int32
	blocked  [][]bool // blocked[a][b]: messages from node a to node b are cut
	draining bool     // a paused node's inbox is being handed to it
	healing  bool     // the final phase: no new faults, no new client work
	quiet    bool     // the network no longer loses or duplicates
	topicOK  bool
	res      Result
	hash     interface {
		Write([]byte) (int, error)
		Sum64() uint64
	}
	leaders map[string]int32 // "group/term" -> the node that led it
	hist    history
	logs    []string // diagnostics of the nodes, kept only when Debug is set
	Debug   bool
	// What an interactive session reads (trace.go); recorded only when tracing is
	// on, and never an input to the run: switching it on changes no hash.
	tracing  bool
	trace    []TraceEvent
	flags    []Flag
	ops      []Op
	finished bool
}

// debugf records a line in the run's log when Debug is set (reproducing a seed).
func (w *World) debugf(format string, args ...any) {
	if w.Debug {
		w.logs = append(w.logs, fmt.Sprintf("%8.3f    ", float64(w.now)/float64(ms)/1000)+fmt.Sprintf(format, args...))
	}
}

// Logs returns what the nodes and clients logged (Debug only).
func (w *World) Logs() []string { return w.logs }

func (w *World) violate(format string, args ...any) {
	w.violateAt(w.res.Stats.Events, format, args...)
}

// violateAt is violate for a violation whose evidence is an earlier event (an
// acknowledgement the final log contradicts): an interactive session shows the
// events leading up to that one.
func (w *World) violateAt(event int, format string, args ...any) {
	w.debugf("VIOLATION "+format, args...)
	if w.tracing {
		w.flag(event, fmt.Sprintf(format, args...))
	}
	if len(w.res.Violations) < 20 {
		w.res.Violations = append(w.res.Violations, fmt.Sprintf(format, args...))
	}
}

func (w *World) push(e *event) {
	w.seq++
	e.seq = w.seq
	heap.Push(&w.queue, e)
}

func (w *World) after(delayMs int64, e *event) {
	e.at = w.now + delayMs*ms
	w.push(e)
}

func (w *World) time() core.Time {
	return core.Time{Mono: w.now, Wall: 1_700_000_000_000 + w.now/ms}
}

// nodeTime is the time on a node's own clock.
func (w *World) nodeTime(n *simNode) core.Time {
	if n.frozenUntil != 0 && w.now >= n.frozenUntil {
		n.skew += n.frozenUntil - n.frozenAt // the stall is over; the clock is behind for good
		n.frozenUntil = 0
	}
	t := w.now
	if n.frozenUntil != 0 {
		t = n.frozenAt
	}
	t -= n.skew
	return core.Time{Mono: t, Wall: 1_700_000_000_000 + t/ms}
}

// netDelay draws a message delay; with the fault phase over, delays are short.
func (w *World) netDelay() int64 {
	if w.quiet || w.prof.MaxDelayMs <= 1 {
		return 1
	}
	return 1 + int64(w.rnd.IntN(int(w.prof.MaxDelayMs)))
}

func (w *World) lose() bool { return !w.quiet && w.rnd.IntN(100) < w.prof.DropPct }

// Run executes one simulation and returns what the checker found. plant, if not
// nil, edits every node's configuration (to switch on a planted bug).
func Run(prof Profile, seed uint64, plant func(*core.Config)) Result {
	w := NewWorld(prof, seed, plant)
	w.RunToEnd()
	return w.res
}

// NewWorld builds a cluster ready to run.
func NewWorld(prof Profile, seed uint64, plant func(*core.Config)) *World {
	w := &World{prof: prof, seed: seed, plant: plant, rnd: core.NewRand(seed ^ 0x5eed5eed5eed), hash: fnv.New64a(),
		leaders: map[string]int32{}, nextConn: 1, nextCorr: 1}
	w.res.Profile, w.res.Seed = prof.Name, seed
	w.blocked = make([][]bool, prof.Nodes)
	for i := 0; i < prof.Nodes; i++ {
		w.blocked[i] = make([]bool, prof.Nodes)
		n := &simNode{id: int32(i + 1), fs: storage.NewMemFS(), acked: map[string]pos{}, sawTerm: map[string]int32{},
			seed: seed*1_000_003 + uint64(i)}
		w.nodes = append(w.nodes, n)
		w.start(i)
	}
	w.hist.init(prof.Partitions)
	w.setupClients()
	for _, kind := range []int8{faultCrash, faultPartition, faultSlow, faultStall} {
		w.scheduleFault(kind)
	}
	w.after(250, &event{kind: evCheckpoint})
	return w
}

func (w *World) config(i int) core.Config {
	cfg := core.DefaultConfig()
	n := w.nodes[i]
	cfg.NodeID = n.id
	cfg.Seed = n.seed
	for j := 0; j < w.prof.Nodes; j++ {
		cfg.Peers = append(cfg.Peers, core.Peer{ID: int32(j + 1), Host: fmt.Sprintf("node%d", j+1), Port: 9092})
	}
	cfg.ElectionTimeoutMs, cfg.HeartbeatMs = 150, 30
	cfg.OffsetsPartitions = 2
	cfg.GroupInitialRebalanceDelayMs = 0
	cfg.Log.SegmentBytes = 4096 // small segments, so rolls and multi-segment truncations happen
	cfg.Log.IndexIntervalBytes = 512
	cfg.RetentionCheckMs = 400
	cfg.MaxAppendBytes = 1500 // a few batches per replication message, so catching up takes several
	if w.Debug {
		cfg.Logf = func(format string, args ...any) {
			w.logs = append(w.logs, fmt.Sprintf("%8.3f n%d ", float64(w.now)/float64(ms)/1000, n.id)+fmt.Sprintf(format, args...))
		}
	}
	cfg.OnLeader = func(topicID [16]byte, partition int32, term int32) {
		w.res.Stats.Elections++
		key := fmt.Sprintf("%x/%d/%d", topicID, partition, term)
		if other, taken := w.leaders[key]; taken && other != n.id {
			w.violate("5: two leaders in one term: nodes %d and %d both led group %x/%d in term %d", other, n.id, topicID[:4], partition, term)
		}
		w.leaders[key] = n.id
	}
	if w.plant != nil {
		w.plant(&cfg)
	}
	return cfg
}

// start boots node i on its disk (a first start or a restart after a crash).
func (w *World) start(i int) {
	n := w.nodes[i]
	n.inc++
	n.core = core.New(w.config(i), n.fs)
	if err := n.core.Start(w.nodeTime(n)); err != nil {
		w.violate("8: node %d cannot start on its own disk: %v", n.id, err)
		n.core, n.up = nil, false
		return
	}
	n.up, n.tickAt, n.busyUntil = true, 0, 0
	// Invariant 7: the restarted node has not forgotten what it told its peers.
	for _, g := range n.core.Groups() {
		name := g.Name()
		end, epoch := g.Log.LastPosition()
		if a, ok := n.acked[name]; ok && (end < a.offset || (end == a.offset && epoch < a.epoch)) {
			w.violate("7: node %d acknowledged position (%d, epoch %d) of %s and after a crash holds only (%d, epoch %d)",
				n.id, a.offset, a.epoch, name, end, epoch)
		}
		if t, ok := n.sawTerm[name]; ok && g.Term < t {
			w.violate("7: node %d sent messages in term %d of %s and after a crash is in term %d", n.id, t, name, g.Term)
		}
	}
	w.flush(i)
}

// flush takes a node's outputs, turns them into future events and schedules its
// next timer.
func (w *World) flush(i int) {
	n := w.nodes[i]
	for _, o := range n.core.TakeOutputs() {
		switch o.Kind {
		case core.SendPeer:
			w.sendPeer(i, o)
		case core.Respond:
			w.hash.Write(core.EncodeResponse(o))
			w.respond(o)
		case core.Close:
			w.respondClosed(o.Conn)
		}
	}
	if at, ok := n.core.NextDeadline(); ok && (n.tickAt == 0 || at < n.tickAt) {
		// The deadline is on the node's clock; the event queue runs on the world's.
		n.tickAt = at
		remaining := max(at-w.nodeTime(n).Mono, 0)
		w.push(&event{at: max(w.now, n.frozenUntil) + remaining, kind: evTick, node: i, inc: n.inc})
	}
	for _, f := range n.core.Failures {
		w.violate("8: node %d: %s", n.id, f)
	}
	n.core.Failures = nil
}

func (w *World) sendPeer(from int, o core.Output) {
	to := int(o.Peer) - 1
	if to < 0 || to >= len(w.nodes) {
		return
	}
	n := w.nodes[from]
	data := core.EncodePeer(o.Body)
	w.hash.Write(data)
	w.res.Stats.PeerMessages++
	// What the node has now told a peer is what a crash must not make it forget.
	switch m := o.Body.(type) {
	case *kmsg.PeerAppendResponse:
		name := groupName(n.core, m.TopicId, m.Partition)
		if m.Success {
			n.acked[name] = pos{m.MatchOffset, m.MatchEpoch}
		}
		n.sawTerm[name] = max(n.sawTerm[name], m.Term)
	case *kmsg.PeerVoteResponse:
		if !m.PreVote {
			name := groupName(n.core, m.TopicId, m.Partition)
			n.sawTerm[name] = max(n.sawTerm[name], m.Term)
		}
	case *kmsg.PeerVoteRequest:
		if !m.PreVote {
			name := groupName(n.core, m.TopicId, m.Partition)
			n.sawTerm[name] = max(n.sawTerm[name], m.Term)
		}
	case *kmsg.PeerAppendRequest:
		name := groupName(n.core, m.TopicId, m.Partition)
		n.sawTerm[name] = max(n.sawTerm[name], m.Term)
	}
	if w.blocked[from][to] {
		w.res.Stats.Dropped++
		return
	}
	if w.lose() {
		w.res.Stats.Dropped++
		return
	}
	copies := 1
	if !w.quiet && w.rnd.IntN(100) < w.prof.DupPct {
		copies = 2
		w.res.Stats.Duplicated++
	}
	for c := 0; c < copies; c++ {
		w.after(w.netDelay(), &event{kind: evPeer, node: to, from: n.id, data: data})
	}
}

func groupName(n *core.Node, id [16]byte, partition int32) string {
	if partition < 0 {
		return "metadata"
	}
	for _, g := range n.Groups() {
		if g.TopicID == id && g.Partition == partition {
			return g.Name()
		}
	}
	return fmt.Sprintf("%x-%d", id[:4], partition)
}

// deliver hands one event to a node, followed, as the seed decides, by other
// events due for the same node at the same instant, and then ends the batch.
func (w *World) deliver(i int, first core.Event) {
	n := w.nodes[i]
	now := w.nodeTime(n)
	n.core.Handle(now, first)
	// (Not while a paused node's inbox is being drained: what is in the queue arrived
	// after everything in the inbox and must not be handled before it.)
	for !w.draining && len(w.queue) > 0 && w.queue[0].at == w.now && w.queue[0].node == i && w.rnd.IntN(2) == 0 {
		next := w.queue[0]
		ev := w.nodeEvent(next)
		if ev == nil {
			break
		}
		heap.Pop(&w.queue)
		w.note(next)
		n.core.Handle(now, ev)
	}
	n.core.EndBatch(now)
	w.flush(i)
}

// nodeEvent converts a queued event into the core's event, or nil if it is not
// something a node handles (or the node is not in a state to handle it).
func (w *World) nodeEvent(e *event) core.Event {
	n := w.nodes[e.node]
	switch e.kind {
	case evPeer:
		m, err := core.DecodePeer(e.data)
		if err != nil {
			w.violate("8: a peer message does not decode: %v", err)
			return nil
		}
		return &core.PeerMessage{From: e.from, Msg: m}
	case evRequest:
		return e.req
	case evConnClosed:
		return core.ConnClosed{Conn: e.conn}
	case evTick:
		if e.inc != n.inc {
			return nil
		}
		n.tickAt = 0
		return core.Tick{}
	}
	return nil
}

// note mixes a delivered event into the run's hash.
func (w *World) note(e *event) {
	w.res.Stats.Events++
	var b [24]byte
	put := func(at int, v uint64) {
		for i := 0; i < 8; i++ {
			b[at+i] = byte(v >> (8 * i))
		}
	}
	put(0, uint64(e.at))
	put(8, uint64(e.kind)<<32|uint64(uint32(e.node)))
	put(16, uint64(e.corr)<<32|uint64(uint32(e.client)))
	w.hash.Write(b[:])
	w.hash.Write(e.data)
	if w.tracing {
		w.traceEvent(e)
	}
}

// step processes the next event. It returns false when the queue is empty.
func (w *World) step() bool {
	if len(w.queue) == 0 {
		return false
	}
	e := heap.Pop(&w.queue).(*event)
	w.now = e.at
	w.note(e)
	switch e.kind {
	case evTick, evPeer, evRequest, evConnClosed:
		n := w.nodes[e.node]
		if !n.up {
			return true // a crashed node hears nothing
		}
		if n.busyUntil > w.now || len(n.inbox) > 0 {
			// A slow disk: the node gets to this later, and in the order things
			// arrived. (An earlier version re-queued each event at the end of the
			// pause; overlapping pauses could then hand a node two requests in the
			// opposite order to their arrival, which no real process does, and the
			// checker reported the consequences as violations.)
			n.inbox = append(n.inbox, e)
			return true
		}
		w.handle(e)
	case evWake:
		n := w.nodes[e.node]
		if !n.up || n.busyUntil > w.now {
			return true // crashed meanwhile, or the pause was extended and a later wake-up is queued
		}
		inbox := n.inbox
		n.inbox = nil
		w.draining = true
		for _, q := range inbox {
			if n.up {
				w.handle(q)
			}
		}
		w.draining = false
	case evResponse:
		w.clients[e.client].response(e.corr, e.body)
	case evClient:
		w.clients[e.client].timer(e.token)
	case evFault:
		w.fault(e)
	case evCheckpoint:
		w.checkPrefixes()
		if !w.healing {
			w.after(250, &event{kind: evCheckpoint})
		}
	}
	return true
}

// handle gives one queued event to its node.
func (w *World) handle(e *event) {
	if ev := w.nodeEvent(e); ev != nil {
		if e.kind == evRequest {
			w.res.Stats.Requests++
		}
		w.deliver(e.node, ev)
	}
}

// RunToEnd runs the fault phase, heals the cluster, waits for it to converge, reads
// everything back and judges the run.
func (w *World) RunToEnd() {
	for w.now < w.prof.RunMs*ms && w.step() {
	}
	w.Finish()
}

// Finish ends the fault phase wherever it has got to: it heals the cluster, waits
// for it to converge, reads everything back and judges the run. RunToEnd calls it
// at the end of the profile's fault phase; an interactive session calls it when
// its user asks for the verdict.
func (w *World) Finish() {
	if w.finished {
		return
	}
	w.finished = true
	// Heal: no more faults, every link restored, every node restarted, and the
	// clients finish what they have in hand and start nothing new.
	w.healing, w.quiet = true, true
	for a := range w.blocked {
		for b := range w.blocked[a] {
			w.blocked[a][b] = false
		}
	}
	for i, n := range w.nodes {
		if !n.up {
			w.res.Stats.Restarts++
			w.start(i)
		}
		if n.busyUntil > w.now || len(n.inbox) > 0 {
			n.busyUntil = w.now
			w.push(&event{at: w.now, kind: evWake, node: i})
		}
		if n.frozenUntil != 0 {
			n.frozenUntil = w.now // clocks run again (each stays behind by what it lost)
		}
	}
	deadline := w.now + settleMaxMs*ms
	for next := w.now; w.now < deadline; {
		if !w.step() {
			break
		}
		if w.now >= next {
			next = w.now + 100*ms
			if w.converged() {
				w.res.Converged = true
				break
			}
		}
	}
	if w.res.Converged {
		w.finalReads()
	} else {
		w.violate("0: the cluster did not converge within %d s of virtual time after every fault was healed: %s", settleMaxMs/1000, w.whyNotConverged())
	}
	w.checkPrefixes()
	w.judge()
	for _, n := range w.nodes {
		for _, p := range n.fs.Paths() {
			data, _ := n.fs.Contents(p)
			w.hash.Write([]byte(p))
			w.hash.Write(data)
		}
	}
	w.res.Hash = w.hash.Sum64()
	w.res.Stats.VirtualMs = w.now / ms
	for _, n := range w.nodes {
		if n.core != nil {
			w.res.Stats.Truncations += int(n.core.Stats.Truncations)
		}
	}
	sort.Strings(w.res.Violations)
}

// converged reports whether every group has exactly one ready leader and every
// replica holds the leader's whole log with the same high watermark.
func (w *World) converged() bool { return w.whyNotConverged() == "" }

func (w *World) whyNotConverged() string {
	if !w.topicOK {
		return "the admin client was never told that the data topic exists"
	}
	var ref []core.GroupInfo
	for _, n := range w.nodes {
		if !n.up {
			return fmt.Sprintf("node %d is down", n.id)
		}
		groups := n.core.Groups()
		if ref == nil {
			ref = groups
		}
		if len(groups) != len(ref) {
			return fmt.Sprintf("node %d has %d groups, node 1 has %d", n.id, len(groups), len(ref))
		}
	}
	for gi := range ref {
		leader := -1
		for i, n := range w.nodes {
			g := n.core.Groups()[gi]
			if g.Role == "leader" && g.Ready {
				if leader >= 0 {
					return fmt.Sprintf("%s has two ready leaders", g.Name())
				}
				leader = i
			}
		}
		if leader < 0 {
			return fmt.Sprintf("%s has no ready leader", ref[gi].Name())
		}
		lg := w.nodes[leader].core.Groups()[gi]
		for _, n := range w.nodes {
			g := n.core.Groups()[gi]
			if g.Log.End() != lg.Log.End() || g.HighWatermark != lg.Log.End() {
				return fmt.Sprintf("%s: node %d is at end %d, high watermark %d; the leader's log ends at %d",
					g.Name(), n.id, g.Log.End(), g.HighWatermark, lg.Log.End())
			}
		}
	}
	for _, c := range w.clients {
		if !c.idle() {
			return "a client is still waiting for an answer"
		}
	}
	return ""
}

// ---------------------------------------------------------------- faults

const (
	faultCrash int8 = iota
	faultRestart
	faultPartition
	faultHeal
	faultSlow
	faultStall
)

func (w *World) scheduleFault(kind int8) {
	mean := map[int8]int64{faultCrash: w.prof.CrashMeanMs, faultPartition: w.prof.PartitionMeanMs, faultSlow: w.prof.SlowMeanMs,
		faultStall: w.prof.StallMeanMs}[kind]
	if mean <= 0 {
		return
	}
	w.after(1+int64(w.rnd.IntN(int(2*mean))), &event{kind: evFault, fault: kind})
}

func (w *World) fault(e *event) {
	if w.healing {
		return
	}
	switch e.fault {
	case faultCrash:
		w.scheduleFault(faultCrash)
		down := 0
		for _, n := range w.nodes {
			if !n.up {
				down++
			}
		}
		i := w.rnd.IntN(len(w.nodes))
		if down >= w.prof.MaxDown || !w.nodes[i].up {
			return
		}
		w.crash(i)
		w.after(1+int64(w.rnd.IntN(int(w.prof.DownMaxMs))), &event{kind: evFault, fault: faultRestart, node: i})
	case faultRestart:
		if !w.nodes[e.node].up {
			w.res.Stats.Restarts++
			w.start(e.node)
		}
	case faultPartition:
		w.scheduleFault(faultPartition)
		w.res.Stats.Partitions++
		// Cut a random set of nodes off from the rest, in one direction or both.
		side := make([]bool, len(w.nodes))
		for i := range side {
			side[i] = w.rnd.IntN(2) == 0
		}
		oneWay := w.rnd.IntN(3) == 0
		for a := range w.nodes {
			for b := range w.nodes {
				if side[a] != side[b] && (!oneWay || side[a]) {
					w.blocked[a][b] = true
				}
			}
		}
		w.after(1+int64(w.rnd.IntN(int(w.prof.PartitionMaxMs))), &event{kind: evFault, fault: faultHeal})
	case faultHeal:
		for a := range w.blocked {
			for b := range w.blocked[a] {
				w.blocked[a][b] = false
			}
		}
	case faultStall:
		w.scheduleFault(faultStall)
		n := w.nodes[w.rnd.IntN(len(w.nodes))]
		if n.up && n.frozenUntil == 0 {
			w.res.Stats.ClockStalls++
			n.frozenAt = w.now
			n.frozenUntil = w.now + (1+int64(w.rnd.IntN(int(w.prof.StallMaxMs))))*ms
		}
	case faultSlow:
		w.scheduleFault(faultSlow)
		n := w.nodes[w.rnd.IntN(len(w.nodes))]
		if n.up {
			w.res.Stats.SlowDisks++
			n.busyUntil = max(n.busyUntil, w.now+(1+int64(w.rnd.IntN(int(w.prof.SlowMaxMs))))*ms)
			w.push(&event{at: n.busyUntil, kind: evWake, node: int(n.id) - 1})
		}
	}
}

// crash kills node i: its memory is gone, and its disk keeps what was synced plus
// an arbitrary part of what was not.
func (w *World) crash(i int) {
	n := w.nodes[i]
	w.crashWith(i, func() { n.fs.Crash(w.rnd, w.prof.Torn) })
}
