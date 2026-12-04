package core

import (
	"fmt"
	"hash/crc32"
	"sort"
	"strings"

	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/internal/storage"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// Replication: one Raft group per partition and one for the metadata log
// (docs/DESIGN.md 6). The partition's log is the Raft log. Entries are record
// batches and zero-width epoch markers; a position (offset, epoch) is a cut of that
// sequence, and everything Raft says about (index, term) is said here about
// positions.
//
// A group with a single voter runs the same code with a quorum of one: it is its
// own leader from the moment it is opened and commits what its own disk holds.

type raftRole int8

const (
	roleFollower raftRole = iota
	rolePreCandidate
	roleCandidate
	roleLeader
)

func (r raftRole) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[r]
}

// position is a cut of a log: everything before offset, and of the markers that
// sit at offset, those up to epoch.
type position struct {
	offset int64
	epoch  int32
}

func (a position) less(b position) bool {
	if a.offset != b.offset {
		return a.offset < b.offset
	}
	return a.epoch < b.epoch
}

// progress is what a leader knows about one follower.
type progress struct {
	id       int32
	next     position // the position the next message will follow
	match    position // the newest position the follower is known to hold durably
	matched  bool
	inflight bool  // a message is out and unanswered; nothing more is sent until the heartbeat timer says so
	lastSent int64 // Mono time of the last message
	sentHW   int64 // the high watermark the follower was last told
	ackRound int64 // the newest Round the follower has answered in this term
	ackAt    int64 // Mono time of its last answer in this term
	behind   bool  // logged once: it needs offsets this log no longer has
}

// readWait is a read waiting for proof that this node is still the leader.
type readWait struct {
	round int64
	done  func(ok bool)
}

// raftState is the replication state of one group on this node.
type raftState struct {
	multi    bool // more than one voter
	role     raftRole
	term     int32
	vote     int32 // the node voted for in term; -1 if none
	leader   int32 // the leader of term as far as this node knows; -1 if unknown
	deadline int64 // Mono time at which, with nothing heard, an election starts
	timer    *timer
	heardAt  int64 // Mono time the current leader was last heard from
	votes    []bool
	peers    []progress
	ready    bool // leader: a commit point of this term exists (the marker is committed)
	round    int64
	// suspect is set when the epoch table had to be rebuilt from the batches: the
	// node may under-report its last epoch, so it neither votes nor stands until it
	// has accepted entries from a leader (DESIGN.md 6.7).
	suspect bool
	// follower: an answer owed to the leader once the log is synced.
	ackPending bool
	ackTo      int32
	ackPos     position
	ackRound   int64
	leaderHW   int64
	readWaits  []readWait
	hint       int64 // the commit hint last persisted (metadata group only)
	keepHint   bool
}

const hardStateFile = "hardstate"

var hardStateCRC = crc32.MakeTable(crc32.Castagnoli)

// ---------------------------------------------------------------- identity

// groupID names a partition's Raft group on the wire.
func (p *partition) groupID() ([16]byte, int32) {
	if p.topic == nil {
		return [16]byte{}, -1
	}
	return p.topic.id, p.index
}

func (p *partition) name() string {
	if p.topic == nil {
		return "metadata"
	}
	return fmt.Sprintf("%s-%d", p.topic.name, p.index)
}

// groupFor finds the partition a peer message is about; nil if this node does not
// (or does not yet) have it.
func (n *Node) groupFor(id [16]byte, index int32) *partition {
	if index == -1 && id == ([16]byte{}) {
		return n.metaPart
	}
	t := n.meta.byID[id]
	if t == nil || index < 0 || int(index) >= len(t.parts) {
		return nil
	}
	return t.parts[index]
}

func (n *Node) sendPeer(to int32, msg kmsg.Message) {
	n.out = append(n.out, Output{Kind: SendPeer, Peer: to, Body: msg})
}

func (p *partition) isLeader() bool { return p.r.role == roleLeader }

// leaderID is the node this replica believes leads the group, or -1.
func (p *partition) leaderID() int32 {
	if p.r.role == roleLeader {
		return p.n.cfg.NodeID
	}
	return p.r.leader
}

func (p *partition) lastPosition() position {
	o, e := p.log.LastPosition()
	return position{o, e}
}

// touch makes sure the partition gets its turn at the end of this batch of events.
func (p *partition) touch() {
	if !p.dirty {
		p.dirty = true
		p.n.dirty = append(p.n.dirty, p)
	}
}

// ---------------------------------------------------------------- hard state

// loadHardState reads the group's term, vote and commit hint. A missing file is a
// group that has never voted. The term is never below the newest epoch in the log.
func (p *partition) loadHardState() error {
	r := &p.r
	r.term, r.vote, r.hint = 0, -1, 0
	raw, err := storage.ReadFile(p.n.fs, p.dir+"/"+hardStateFile)
	if err != nil {
		return err
	}
	if raw != nil {
		text := string(raw)
		at := strings.LastIndex(text, "crc32c ")
		var sum uint32
		if at < 0 {
			return fmt.Errorf("%s: damaged %s file", p.dir, hardStateFile)
		}
		if _, err := fmt.Sscanf(text[at:], "crc32c %08x", &sum); err != nil || sum != crc32.Checksum([]byte(text[:at]), hardStateCRC) {
			return fmt.Errorf("%s: %s fails its checksum", p.dir, hardStateFile)
		}
		if _, err := fmt.Sscanf(text[:at], "heartwood-hardstate 1\nterm=%d\nvote=%d\ncommit=%d\n", &r.term, &r.vote, &r.hint); err != nil {
			return fmt.Errorf("%s: unreadable %s: %v", p.dir, hardStateFile, err)
		}
	}
	if last := p.log.LastEpoch(); last > r.term {
		r.term, r.vote = last, -1
	}
	return nil
}

// saveHardState makes the term, vote and commit hint durable. It must complete
// before any message that depends on them leaves the node; outputs are only handed
// to the host after the handler returns, so writing here is early enough.
func (p *partition) saveHardState() {
	r := &p.r
	if !r.multi {
		return
	}
	body := fmt.Sprintf("heartwood-hardstate 1\nterm=%d\nvote=%d\ncommit=%d\n", r.term, r.vote, r.hint)
	text := fmt.Sprintf("%scrc32c %08x\n", body, crc32.Checksum([]byte(body), hardStateCRC))
	if err := storage.WriteFileAtomic(p.n.fs, p.dir, hardStateFile, []byte(text)); err != nil {
		p.fail(err)
	}
}

// ---------------------------------------------------------------- elections

// initRaft sets up the replication state of a freshly opened partition.
func (p *partition) initRaft() error {
	n := p.n
	r := &p.r
	r.multi = len(n.voters) > 1
	r.leader, r.vote = -1, -1
	if !r.multi {
		// One voter: it leads from the moment the partition is opened, in a new
		// epoch each time, and everything it recovered is committed.
		r.term = p.log.LastEpoch() + 1
		r.role, r.leader, r.ready = roleLeader, n.cfg.NodeID, true
		if err := p.log.StartEpoch(r.term); err != nil {
			return err
		}
		p.epoch = r.term
		p.hw = p.log.End()
		return p.rebuildProducers()
	}
	if err := p.loadHardState(); err != nil {
		return err
	}
	p.epoch = r.term
	p.hw = p.log.Start()
	if r.keepHint {
		p.hw = max(p.hw, min(r.hint, p.log.End()))
	}
	r.suspect = p.log.Recovered.EpochsRebuilt && p.log.End() > p.log.Start()
	if r.suspect {
		n.logf("%s: the epoch table was rebuilt; not voting until re-synced from a leader", p.name())
	}
	p.resetElection()
	return nil
}

func (n *Node) electionBase() int64 { return n.cfg.ElectionTimeoutMs * Millisecond }

// resetElection pushes the election deadline one randomised timeout into the future.
func (p *partition) resetElection() {
	n := p.n
	base := n.electionBase()
	p.r.deadline = n.now.Mono + base + int64(n.rnd.IntN(int(base/Millisecond)+1))*Millisecond
	p.armElection()
}

func (p *partition) armElection() {
	if p.r.timer == nil {
		p.r.timer = p.n.schedule(max(p.r.deadline-p.n.now.Mono, 0), p.onElectionTimer)
	}
}

// electSoon makes this replica stand for election almost at once (the node a new
// partition's first leadership is offered to, DESIGN.md 6.3).
func (p *partition) electSoon() {
	if !p.r.multi || p.r.role == roleLeader {
		return
	}
	p.r.deadline = p.n.now.Mono
	if p.r.timer != nil {
		p.r.timer.cancelled = true
		p.r.timer = nil
	}
	p.armElection()
}

func (p *partition) onElectionTimer() {
	r := &p.r
	r.timer = nil
	if p.deleted || p.failed || r.role == roleLeader {
		return
	}
	if p.n.now.Mono < r.deadline {
		p.armElection()
		return
	}
	p.resetElection()
	if r.suspect {
		return
	}
	// Pre-vote: ask whether an election could succeed before touching the term.
	r.role = rolePreCandidate
	r.leader = -1
	p.startVote(r.term+1, true)
}

func (p *partition) startVote(term int32, pre bool) {
	n := p.n
	r := &p.r
	r.votes = make([]bool, len(n.voters))
	last := p.lastPosition()
	id, index := p.groupID()
	for i, v := range n.voters {
		if v == n.cfg.NodeID {
			r.votes[i] = true
			continue
		}
		n.sendPeer(v, &kmsg.PeerVoteRequest{TopicId: id, Partition: index, Term: term,
			LastOffset: last.offset, LastEpoch: last.epoch, PreVote: pre})
	}
}

func (p *partition) countVotes() int {
	c := 0
	for _, v := range p.r.votes {
		if v {
			c++
		}
	}
	return c
}

// setTerm moves to a newer term: the vote is cleared, the change made durable, and
// whatever role the node had is given up.
func (p *partition) setTerm(term int32) {
	r := &p.r
	r.term, r.vote = term, -1
	p.epoch = term
	// An answer owed to the previous term's leader is void: its position may be
	// about to be truncated away by the new leader, and its round number belongs to
	// another leader's counter. Carrying either over would let the new leader count
	// a position this node does not hold, or pass a read barrier on an answer that
	// was never given to it.
	r.ackPending, r.ackPos, r.ackRound = false, position{}, 0
	p.saveHardState()
	p.becomeFollower(-1)
}

// becomeFollower gives up leadership or candidacy.
func (p *partition) becomeFollower(leader int32) {
	r := &p.r
	was := r.role
	r.role, r.votes, r.peers, r.ready = roleFollower, nil, nil, false
	r.leader = leader
	if was == roleLeader {
		p.n.logf("%s: no longer leader (term %d)", p.name(), r.term)
		p.producers = nil
		reads := r.readWaits
		r.readWaits = nil
		for _, w := range reads {
			w.done(false)
		}
		p.abortWaits(errNotLeaderOrFollower)
		p.n.lostLeadership(p)
		p.resetElection()
	}
}

func (p *partition) hearingFromLeader() bool {
	r := &p.r
	if r.role == roleLeader {
		return true
	}
	return r.leader >= 0 && p.n.now.Mono-r.heardAt < p.n.electionBase()
}

func (p *partition) handleVoteRequest(from int32, m *kmsg.PeerVoteRequest) {
	n := p.n
	r := &p.r
	id, index := p.groupID()
	reply := func(term int32, granted bool) {
		n.sendPeer(from, &kmsg.PeerVoteResponse{TopicId: id, Partition: index, Term: term, Granted: granted, PreVote: m.PreVote})
	}
	last := p.lastPosition()
	upToDate := m.LastEpoch > last.epoch || (m.LastEpoch == last.epoch && m.LastOffset >= last.offset)
	if n.cfg.TestPlantVoteAnyLog {
		upToDate = true
	}
	if m.PreVote {
		if m.Term > r.term && upToDate && !p.hearingFromLeader() && !r.suspect {
			reply(m.Term, true)
		} else {
			reply(r.term, false)
		}
		return
	}
	if m.Term < r.term {
		reply(r.term, false)
		return
	}
	if m.Term > r.term {
		if p.hearingFromLeader() {
			return // a healthy leader is not deposed by a node that cannot hear it
		}
		p.setTerm(m.Term)
	}
	granted := (r.vote == -1 || r.vote == from) && upToDate && !r.suspect && r.role != roleLeader
	if granted && r.vote != from {
		r.vote = from
		p.saveHardState()
	}
	if granted {
		p.resetElection()
	}
	reply(r.term, granted)
}

func (p *partition) handleVoteResponse(from int32, m *kmsg.PeerVoteResponse) {
	n := p.n
	r := &p.r
	if m.Term > r.term && !(m.PreVote && m.Granted) {
		p.setTerm(m.Term)
		return
	}
	if !m.Granted {
		return
	}
	i := sort.Search(len(n.voters), func(i int) bool { return n.voters[i] >= from })
	if i == len(n.voters) || n.voters[i] != from || r.votes == nil {
		return
	}
	switch {
	case m.PreVote && r.role == rolePreCandidate && m.Term == r.term+1:
		r.votes[i] = true
		if p.countVotes() >= n.quorum {
			// A quorum would vote: now the term is really incremented.
			r.term++
			r.vote = n.cfg.NodeID
			p.epoch = r.term
			p.saveHardState()
			r.role = roleCandidate
			p.resetElection()
			p.startVote(r.term, false)
		}
	case !m.PreVote && r.role == roleCandidate && m.Term == r.term:
		r.votes[i] = true
		if p.countVotes() >= n.quorum {
			p.becomeLeader()
		}
	}
}

// becomeLeader starts the term: the marker (a zero-width entry of this term) is
// written durably at the log end, and replication begins from the position just
// before it.
func (p *partition) becomeLeader() {
	n := p.n
	r := &p.r
	before := p.lastPosition()
	if err := p.log.StartEpoch(r.term); err != nil {
		p.fail(err)
		return
	}
	r.role, r.leader, r.votes, r.ready = roleLeader, n.cfg.NodeID, nil, false
	r.suspect = false
	p.epoch = r.term
	r.peers = r.peers[:0]
	for _, v := range n.voters {
		if v != n.cfg.NodeID {
			r.peers = append(r.peers, progress{id: v, next: before, ackAt: n.now.Mono, sentHW: -1})
		}
	}
	if err := p.rebuildProducers(); err != nil {
		p.fail(err)
		return
	}
	n.logf("%s: leader for term %d from offset %d", p.name(), r.term, before.offset)
	if n.cfg.OnLeader != nil {
		id, index := p.groupID()
		n.cfg.OnLeader(id, index, r.term)
	}
	n.gainedLeadership(p)
	for i := range r.peers {
		p.sendAppend(&r.peers[i])
	}
	p.touch()
}

// ---------------------------------------------------------------- replication: leader

// sendAppend sends one follower whatever follows the position it is believed to hold.
func (p *partition) sendAppend(pr *progress) {
	n := p.n
	r := &p.r
	id, index := p.groupID()
	r.round++
	req := &kmsg.PeerAppendRequest{TopicId: id, Partition: index, Term: r.term,
		PrevOffset: pr.next.offset, PrevEpoch: pr.next.epoch, HighWatermark: p.hw, Round: r.round}
	chunkEnd := pr.next.offset
	if end := p.log.End(); pr.next.offset < end {
		if pr.next.offset < p.log.Start() {
			// It needs offsets retention has already removed here. Bringing it back
			// needs the equivalent of a snapshot install, which is not implemented.
			if !pr.behind {
				pr.behind = true
				n.logf("%s: node %d is at offset %d, below this log's start %d; it cannot be caught up", p.name(), pr.id, pr.next.offset, p.log.Start())
			}
		} else {
			data, err := p.log.Read(pr.next.offset, n.cfg.MaxAppendBytes, end)
			if err != nil {
				p.fail(err)
				return
			}
			req.Batches = data
			for rest := data; len(rest) > 0; {
				h, err := record.ParseHeader(rest)
				if err != nil {
					p.fail(err)
					return
				}
				chunkEnd = h.NextOffset()
				rest = rest[h.Size():]
			}
		}
	}
	for _, e := range p.log.Epochs() {
		after := e.Start > pr.next.offset || (e.Start == pr.next.offset && e.Epoch > pr.next.epoch)
		if after && e.Start <= chunkEnd {
			req.Markers = append(req.Markers, kmsg.PeerAppendRequestPeerEpochMarker{Epoch: e.Epoch, Start: e.Start})
		}
	}
	req.NextOffset = chunkEnd
	pr.inflight, pr.lastSent, pr.sentHW = true, n.now.Mono, p.hw
	n.sendPeer(pr.id, req)
}

// replicate sends to every follower that is idle and has something to learn: new
// entries or a new high watermark.
func (p *partition) replicate() {
	r := &p.r
	last := p.lastPosition()
	for i := range r.peers {
		pr := &r.peers[i]
		if !pr.inflight && (pr.next.less(last) || pr.sentHW < p.hw) {
			p.sendAppend(pr)
		}
	}
}

// heartbeat is the leader's periodic duty: resend to followers that have been
// silent (a lost message is retried here), and step down if a quorum has not been
// heard from for an election timeout.
func (p *partition) heartbeat() {
	n := p.n
	r := &p.r
	interval := n.cfg.HeartbeatMs * Millisecond
	heard := 1
	for i := range r.peers {
		pr := &r.peers[i]
		if n.now.Mono-pr.ackAt < 2*n.electionBase() {
			heard++
		}
		if n.now.Mono-pr.lastSent >= interval {
			p.sendAppend(pr)
		}
	}
	if heard < n.quorum {
		n.logf("%s: lost contact with a quorum; stepping down from term %d", p.name(), r.term)
		p.becomeFollower(-1)
	}
}

func (p *partition) peer(id int32) *progress {
	for i := range p.r.peers {
		if p.r.peers[i].id == id {
			return &p.r.peers[i]
		}
	}
	return nil
}

func (p *partition) handleAppendResponse(from int32, m *kmsg.PeerAppendResponse) {
	n := p.n
	r := &p.r
	if n.cfg.TestPlantNoTermCheck && r.role == roleLeader {
		m.Term = r.term // the planted bug: whatever term the answer is from, count it
	}
	if m.Term > r.term {
		p.setTerm(m.Term)
		return
	}
	pr := p.peer(from)
	if r.role != roleLeader || m.Term != r.term || pr == nil {
		return
	}
	if m.Round > r.round {
		return // not an answer to anything this leader sent
	}
	pr.ackAt, pr.inflight = n.now.Mono, false
	if m.Round > pr.ackRound {
		pr.ackRound = m.Round
	}
	if m.Success {
		pos := position{m.MatchOffset, m.MatchEpoch}
		if !pr.matched || pr.match.less(pos) {
			pr.match, pr.matched = pos, true
		}
		if pr.next.less(pr.match) {
			pr.next = pr.match
		}
		p.advance()
	} else {
		// The follower does not hold the position asked about. It answered with
		// the end of the newest epoch it has at or below that one; step back to
		// the newest position both logs hold.
		next := p.commonPosition(m.MatchEpoch, m.MatchOffset)
		if pr.matched && next.less(pr.match) {
			next = pr.match // an old answer overtaken by a newer one
		}
		pr.next = next
	}
	p.checkReads()
	if r.role == roleLeader && !pr.inflight && (pr.next.less(p.lastPosition()) || pr.sentHW < p.hw) {
		p.sendAppend(pr)
	}
}

// commonPosition turns a follower's hint (its newest epoch at or below the one
// asked about, and where that epoch ends in its log) into the newest position
// both logs can hold.
func (p *partition) commonPosition(epoch int32, end int64) position {
	if epoch < 0 {
		return position{0, -1}
	}
	mine, myEnd := p.log.EndOffsetFor(epoch)
	switch {
	case mine < 0:
		return position{0, -1}
	case mine == epoch:
		return position{min(end, myEnd), epoch}
	}
	return position{myEnd, mine}
}

// quorumCommit returns the offset a quorum durably holds and whether that commit
// point belongs to this leader's term (it includes the marker), which is Raft's
// condition for counting it at all.
func (p *partition) quorumCommit(local int64) (int64, bool) {
	n := p.n
	r := &p.r
	matches := make([]position, 0, len(r.peers)+1)
	matches = append(matches, position{local, p.log.EpochAt(local)})
	for i := range r.peers {
		if r.peers[i].matched {
			matches = append(matches, r.peers[i].match)
		}
	}
	if len(matches) < n.quorum {
		return 0, false
	}
	sort.Slice(matches, func(i, j int) bool { return matches[j].less(matches[i]) })
	q := matches[n.quorum-1]
	if q.epoch != r.term && !n.cfg.TestPlantCommitOldTerm {
		return 0, false
	}
	return q.offset, q.epoch == r.term
}

// readBarrier calls done(true) once this node has proof it is still the group's
// leader as of now: a quorum has answered a message sent after this call (Raft's
// ReadIndex). done(false) means it is not, or stopped being, the leader.
func (p *partition) readBarrier(done func(ok bool)) {
	r := &p.r
	switch {
	case r.role != roleLeader || !r.ready:
		done(false)
	case !r.multi || p.n.cfg.TestPlantNoReadBarrier:
		done(true)
	default:
		r.readWaits = append(r.readWaits, readWait{r.round, done})
		for i := range r.peers {
			p.sendAppend(&r.peers[i])
		}
	}
}

func (p *partition) checkReads() {
	n := p.n
	r := &p.r
	for len(r.readWaits) > 0 && r.role == roleLeader {
		w := r.readWaits[0]
		acked := 1
		for i := range r.peers {
			if r.peers[i].ackRound > w.round {
				acked++
			}
		}
		if acked < n.quorum {
			return
		}
		r.readWaits = r.readWaits[1:]
		w.done(true)
	}
}

// ---------------------------------------------------------------- replication: follower

func (p *partition) handleAppendRequest(from int32, m *kmsg.PeerAppendRequest) {
	n := p.n
	r := &p.r
	id, index := p.groupID()
	refuse := func(epoch int32, end int64) {
		n.sendPeer(from, &kmsg.PeerAppendResponse{TopicId: id, Partition: index, Term: r.term,
			MatchOffset: end, MatchEpoch: epoch, Round: m.Round})
	}
	if m.Term < r.term && !n.cfg.TestPlantNoTermCheck {
		refuse(-1, -1)
		return
	}
	if m.Term > r.term {
		p.setTerm(m.Term)
	}
	if r.role == roleLeader {
		if !n.cfg.TestPlantNoTermCheck {
			n.logf("%s: a second leader (node %d) in term %d; ignoring it", p.name(), from, r.term)
			return
		}
		p.becomeFollower(from)
	}
	if r.role != roleFollower {
		p.becomeFollower(from)
	}
	r.leader, r.heardAt = from, n.now.Mono
	p.resetElection()
	if !p.log.Holds(m.PrevOffset, m.PrevEpoch) {
		refuse(p.log.EndOffsetFor(m.PrevEpoch))
		return
	}
	// Walk the entries. One this log already has is skipped; at the first it
	// lacks, whatever it holds beyond that point conflicts with the leader's log
	// and is removed, and the rest is appended.
	cur := position{m.PrevOffset, m.PrevEpoch}
	diverged := false
	cut := func() bool {
		if diverged {
			return true
		}
		diverged = true
		if last := p.lastPosition(); !cur.less(last) {
			return true
		}
		if cur.offset < p.hw {
			// Never: committed entries are in every later leader's log.
			p.fail(fmt.Errorf("refusing to truncate to offset %d, below the high watermark %d (leader %d, term %d)", cur.offset, p.hw, from, m.Term))
			return false
		}
		if err := p.log.TruncateToPosition(cur.offset, cur.epoch); err != nil {
			p.fail(err)
			return false
		}
		n.Stats.Truncations++
		return true
	}
	marker := func(e kmsg.PeerAppendRequestPeerEpochMarker) bool {
		if e.Start != cur.offset || e.Epoch <= cur.epoch {
			return false
		}
		if !diverged && p.log.Holds(e.Start, e.Epoch) {
			cur.epoch = e.Epoch
			return true
		}
		if !cut() {
			return false
		}
		if err := p.log.StartEpoch(e.Epoch); err != nil {
			p.fail(err)
			return false
		}
		cur.epoch = e.Epoch
		return true
	}
	markers := m.Markers
	ok := true
	for rest := m.Batches; ok && len(rest) > 0; {
		h, err := record.ParseHeader(rest)
		if err != nil || h.Size() > len(rest) {
			ok = false
			break
		}
		batch := rest[:h.Size()]
		rest = rest[h.Size():]
		for ok && len(markers) > 0 && markers[0].Start <= h.BaseOffset && markers[0].Epoch <= h.LeaderEpoch {
			ok = marker(markers[0])
			markers = markers[1:]
		}
		if !ok || h.BaseOffset != cur.offset || h.LeaderEpoch != cur.epoch {
			ok = false
			break
		}
		if !diverged && h.BaseOffset < p.log.End() && p.log.EpochAt(h.BaseOffset) == h.LeaderEpoch {
			cur.offset = h.NextOffset() // already here: the same batch, by log matching
			continue
		}
		if !cut() {
			return
		}
		if err := p.log.AppendAt(batch); err != nil {
			p.fail(err)
			return
		}
		n.Stats.BatchesReplicated++
		cur.offset = h.NextOffset()
	}
	for ok && len(markers) > 0 {
		ok = marker(markers[0])
		markers = markers[1:]
	}
	if p.failed {
		return
	}
	if !ok {
		n.logf("%s: malformed entries from node %d (term %d); ignored", p.name(), from, m.Term)
		return
	}
	r.suspect = false
	// The answer waits for the end of this batch of events, when the log is synced.
	if !r.ackPending || r.ackPos.less(cur) {
		r.ackPos = cur
	}
	r.ackPending, r.ackTo, r.ackRound, r.leaderHW = true, from, max(r.ackRound, m.Round), m.HighWatermark
	if n.cfg.TestPlantAckBeforeSync {
		p.followerCommit()
		return
	}
	p.touch()
}

// followerCommit is a follower's share of EndBatch: its log is durable now, so it
// tells the leader how far the two logs agree and adopts the leader's high
// watermark as far as that agreement reaches.
func (p *partition) followerCommit() {
	n := p.n
	r := &p.r
	if !r.ackPending || r.role != roleFollower {
		r.ackPending = false
		return
	}
	r.ackPending = false
	id, index := p.groupID()
	n.sendPeer(r.ackTo, &kmsg.PeerAppendResponse{TopicId: id, Partition: index, Term: r.term, Success: true,
		MatchOffset: r.ackPos.offset, MatchEpoch: r.ackPos.epoch, Round: r.ackRound})
	if hw := min(r.leaderHW, r.ackPos.offset); hw > p.hw {
		p.hw = hw
		p.committed()
	}
}

// committed runs when the high watermark has advanced on any replica.
func (p *partition) committed() {
	if p.r.keepHint && p.r.multi && p.hw > p.r.hint {
		// The metadata image is rebuilt up to this hint after a restart; it is
		// written before the records below it are applied.
		p.r.hint = p.hw
		p.saveHardState()
	}
	if p.onCommit != nil {
		p.onCommit()
	}
}

// ---------------------------------------------------------------- dispatch

func (n *Node) handlePeer(e *PeerMessage) {
	if len(n.voters) < 2 {
		return
	}
	known := false
	for _, v := range n.voters {
		known = known || (v == e.From && v != n.cfg.NodeID)
	}
	if !known {
		return
	}
	var p *partition
	switch m := e.Msg.(type) {
	case *kmsg.PeerVoteRequest:
		if p = n.groupFor(m.TopicId, m.Partition); p != nil && !p.failed && !p.deleted {
			p.handleVoteRequest(e.From, m)
		}
	case *kmsg.PeerVoteResponse:
		if p = n.groupFor(m.TopicId, m.Partition); p != nil && !p.failed && !p.deleted {
			p.handleVoteResponse(e.From, m)
		}
	case *kmsg.PeerAppendRequest:
		if p = n.groupFor(m.TopicId, m.Partition); p != nil && !p.failed && !p.deleted {
			p.handleAppendRequest(e.From, m)
		}
	case *kmsg.PeerAppendResponse:
		if p = n.groupFor(m.TopicId, m.Partition); p != nil && !p.failed && !p.deleted {
			p.handleAppendResponse(e.From, m)
		}
	case *kmsg.PeerIntent:
		n.handleIntent(m)
	}
}

func (n *Node) runHeartbeats() {
	for _, p := range n.allPartitions() {
		if p.r.multi && p.r.role == roleLeader && !p.failed && !p.deleted {
			p.heartbeat()
		}
	}
	n.retryIntents()
	n.schedule(n.cfg.HeartbeatMs*Millisecond, n.runHeartbeats)
}
