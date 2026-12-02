package core

import (
	"encoding/binary"
	"encoding/hex"
	"sort"

	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/internal/storage"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// Consumer groups: the classic rebalance protocol and committed offsets
// (docs/DESIGN.md 7).
//
// A group is coordinated by the leader of the __consumer_offsets partition its id
// hashes to; with one node that is always this node. Everything durable about a
// group is a record in that partition, in Kafka's own formats (kmsg.OffsetCommitKey
// and friends, generated from Kafka's definitions): committed offsets, and the
// group's generation, members and assignments each time a rebalance completes. A
// request that writes such a record is answered when the record is committed, and
// a committed offset becomes visible to OffsetFetch at that same moment. When a
// node starts (in M3: when it becomes the partition's leader) it rebuilds its
// groups by replaying the partition.
//
// What is not durable is the rebalance in progress: who has rejoined so far and
// which requests are parked. Lose that and the members time out and rejoin.

const offsetsTopicName = "__consumer_offsets"

// Coordinator record types: the int16 Kafka writes in front of a record's key.
const (
	coordOffsetCommit  int16 = 1
	coordGroupMetadata int16 = 2
	// Versions of the value formats written: the newest non-flexible ones.
	offsetCommitValueVersion  int16 = 3
	groupMetadataValueVersion int16 = 3
)

type groupState int8

const (
	groupEmpty      groupState = iota // no members; offsets may remain
	groupPreparing                    // a rebalance is collecting JoinGroup requests
	groupCompleting                   // joined; waiting for the leader's SyncGroup
	groupStable                       // assignments are out; members heartbeat
)

func (s groupState) String() string {
	return [...]string{"Empty", "PreparingRebalance", "CompletingRebalance", "Stable"}[s]
}

type committedOffset struct {
	offset      int64
	leaderEpoch int32
	metadata    string
	timestamp   int64
}

type topicPartition struct {
	topic     string
	partition int32
}

type groupMember struct {
	id                     string
	instanceID             *string
	clientID               string
	sessionMs, rebalanceMs int32
	protocols              []kmsg.JoinGroupRequestProtocol
	assignment             []byte
	timer                  *timer     // session timeout
	joinOp                 *pendingOp // a JoinGroup waiting for the rebalance to complete
	syncOp                 *pendingOp // a SyncGroup waiting for the leader's assignment
	synced                 bool       // has sent SyncGroup for the current generation
}

type group struct {
	id           string
	part         *partition // the __consumer_offsets partition that holds this group
	state        groupState
	generation   int32
	protocolType string
	protocol     string
	leader       string
	members      map[string]*groupMember
	order        []string          // member ids in joining order: the order of everything observable
	pending      map[string]*timer // member ids handed out by MEMBER_ID_REQUIRED and not yet used
	offsets      map[topicPartition]committedOffset
	timer        *timer // the rebalance deadline, or the deadline for SyncGroup
	holdForDelay bool   // an initial rebalance waits out its delay even if everyone has joined
}

type coordinator struct {
	groups   map[string]*group
	creating bool          // metadata leader: the offsets topic has been proposed and not yet applied
	waiting  []func(int16) // requests waiting for the offsets topic to exist
	// When the metadata leader was first and last asked to create the topic.
	firstAsked, askedAt int64
}

// ---------------------------------------------------------------- the offsets topic

// ensureOffsetsTopic runs then once __consumer_offsets exists, creating it through
// the metadata log on first use, as Kafka does.
func (n *Node) ensureOffsetsTopic(then func(code int16)) {
	if n.meta.byName[offsetsTopicName] != nil {
		then(errNone)
		return
	}
	c := &n.coord
	if len(c.waiting) == 0 {
		c.firstAsked = n.now.Mono
	}
	c.waiting = append(c.waiting, then)
	// The metadata leader builds the record; waiters are released when it is
	// applied here (topicOpened), or told to try again if it never is.
	c.askedAt = n.now.Mono
	n.sendIntent(intentOffsetsTopic)
}

// offsetsLogConfig is the log configuration of the offsets topic: compacted,
// never trimmed by retention, in segments small enough to compact often.
func offsetsLogConfig(base storage.Config) storage.Config {
	base.Compacted = true
	base.RetentionBytes, base.RetentionMs = -1, -1
	base.SegmentBytes = min(base.SegmentBytes, 16<<20)
	return base
}

// groupPartition returns the offsets partition a group lives in.
func (n *Node) groupPartition(groupID string) *partition {
	t := n.meta.byName[offsetsTopicName]
	if t == nil || len(t.parts) == 0 {
		return nil
	}
	h := uint32(2166136261) // FNV-1a
	for i := 0; i < len(groupID); i++ {
		h = (h ^ uint32(groupID[i])) * 16777619
	}
	return t.parts[h%uint32(len(t.parts))]
}

func (n *Node) group(id string, create bool) *group {
	if n.coord.groups == nil {
		n.coord.groups = map[string]*group{}
	}
	g := n.coord.groups[id]
	if g == nil && create {
		g = &group{id: id, part: n.groupPartition(id), members: map[string]*groupMember{},
			pending: map[string]*timer{}, offsets: map[topicPartition]committedOffset{}}
		n.coord.groups[id] = g
	}
	if g != nil && g.part == nil {
		g.part = n.groupPartition(id)
	}
	return g
}

func coordKey(recType int16, key kmsg.Message) []byte {
	w := kmsg.Writer{B: binary.BigEndian.AppendUint16(nil, uint16(recType))}
	key.Encode(&w, 0)
	return w.B
}

func coordValue(version int16, value kmsg.Message) []byte {
	w := kmsg.Writer{B: binary.BigEndian.AppendUint16(nil, uint16(version))}
	value.Encode(&w, version)
	return w.B
}

// appendCoordinator appends coordinator records to a group's partition and calls
// done when they are committed (or could not be). Only then is each key's latest
// offset noted, which is what compaction keeps: compaction may drop a durable
// record only in favour of a newer one that is itself durable. (Noting the offset
// at append time lost acknowledged commits in the crash test: the old record was
// compacted away while the new one was still unsynced, and then the node crashed.)
func (n *Node) appendCoordinator(p *partition, recs []record.SimpleRecord, done func(code int16)) {
	if p == nil || p.failed || p.deleted {
		done(errCoordinatorNotAvailable)
		return
	}
	if !p.isLeader() {
		done(errNotCoordinator)
		return
	}
	base, last, err := p.append(record.Build(n.now.Wall, false, recs))
	if err != nil {
		done(errKafkaStorageError)
		return
	}
	p.commitWaits = append(p.commitWaits, commitWait{last, func(code int16) {
		if code == errNone {
			for i, r := range recs {
				p.noteKey(r.Key, base+int64(i))
			}
		}
		done(code)
	}})
}

// noteKey records the latest offset at which a key was written.
func (p *partition) noteKey(key []byte, offset int64) {
	if p.keyLatest == nil {
		p.keyLatest = map[string]int64{}
	}
	p.keyLatest[string(key)] = offset
}

// loadOffsetsPartition rebuilds the groups of one offsets partition by replaying
// it: the last committed offset per (group, topic, partition), and each group's
// last recorded generation, members and assignments.
func (n *Node) loadOffsetsPartition(p *partition) error {
	p.keyLatest = nil
	p.loaded = true
	for from := p.log.Start(); from < p.hw; {
		data, err := p.log.Read(from, 1<<20, p.hw)
		if err != nil {
			return err
		}
		if data == nil {
			break
		}
		for len(data) > 0 {
			h, err := record.ParseHeader(data)
			if err != nil {
				return err
			}
			batch := data[:h.Size()]
			data = data[h.Size():]
			from = h.NextOffset()
			if h.IsControl() || h.Codec() != 0 {
				continue
			}
			err = record.EachRecord(batch, func(r record.Record) bool {
				p.noteKey(r.Key, h.BaseOffset+int64(r.OffsetDelta))
				n.applyCoordinatorRecord(p, r, h.BaseTimestamp+r.TimestampDelta)
				return true
			})
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (n *Node) applyCoordinatorRecord(p *partition, r record.Record, timestamp int64) {
	if len(r.Key) < 2 {
		return
	}
	kr := kmsg.NewReader(r.Key[2:])
	switch int16(binary.BigEndian.Uint16(r.Key)) {
	case 0, coordOffsetCommit: // 0 is the same key in Kafka's legacy numbering
		var key kmsg.OffsetCommitKey
		key.Decode(kr, 0)
		if kr.Err() != nil {
			return
		}
		g := n.group(key.Group, true)
		g.part = p
		tp := topicPartition{key.Topic, key.Partition}
		if r.Value == nil {
			delete(g.offsets, tp)
			return
		}
		if len(r.Value) < 2 {
			return
		}
		var v kmsg.OffsetCommitValue
		vr := kmsg.NewReader(r.Value[2:])
		v.Decode(vr, int16(binary.BigEndian.Uint16(r.Value)))
		if vr.Err() == nil {
			g.offsets[tp] = committedOffset{v.Offset, v.LeaderEpoch, v.Metadata, v.CommitTimestamp}
		}
	case coordGroupMetadata:
		var key kmsg.GroupMetadataKey
		key.Decode(kr, 0)
		if kr.Err() != nil {
			return
		}
		g := n.group(key.Group, true)
		g.part = p
		n.dropMembers(g)
		g.state, g.protocol, g.leader = groupEmpty, "", ""
		if r.Value == nil || len(r.Value) < 2 {
			return
		}
		var v kmsg.GroupMetadataValue
		vr := kmsg.NewReader(r.Value[2:])
		v.Decode(vr, int16(binary.BigEndian.Uint16(r.Value)))
		if vr.Err() != nil {
			return
		}
		g.generation, g.protocolType = v.Generation, v.ProtocolType
		if v.Protocol != nil {
			g.protocol = *v.Protocol
		}
		if v.Leader != nil {
			g.leader = *v.Leader
		}
		// The members come back as they were when the rebalance completed. They
		// have one session timeout to make themselves heard, exactly as if this
		// node had never been away.
		for _, mm := range v.Members {
			m := &groupMember{id: mm.MemberId, instanceID: mm.GroupInstanceId, clientID: mm.ClientId,
				sessionMs: mm.SessionTimeout, rebalanceMs: mm.RebalanceTimeout, assignment: mm.Assignment, synced: true,
				protocols: []kmsg.JoinGroupRequestProtocol{{Name: g.protocol, Metadata: mm.Subscription}}}
			g.members[m.id] = m
			g.order = append(g.order, m.id)
			n.touch(g, m)
		}
		if len(g.members) > 0 {
			g.state = groupStable
		}
	}
}

// dropMembers forgets a group's members without telling anyone (used on replay).
func (n *Node) dropMembers(g *group) {
	for _, id := range g.order {
		if m := g.members[id]; m != nil && m.timer != nil {
			m.timer.cancelled = true
		}
	}
	g.members, g.order = map[string]*groupMember{}, nil
}

// compactOffsets removes superseded records from the sealed segments of every
// offsets partition: an older commit for a key that has a newer one, and a
// tombstone once nothing older than it remains.
func (n *Node) compactOffsets() {
	t := n.meta.byName[offsetsTopicName]
	if t == nil {
		return
	}
	for _, p := range t.parts {
		if p.failed || p.deleted || p.log == nil || p.log.Segments() < 2 {
			continue
		}
		if p.r.multi {
			continue // compaction of replicated partitions: DESIGN.md 6.6, not enabled yet
		}
		dropped, err := p.log.Compact(func(offset int64, r record.Record) bool {
			if offset >= p.hw {
				// Not committed yet (a sealed segment can hold such records): its
				// key's latest offset has not been noted, so it must not be judged.
				return true
			}
			if p.keyLatest[string(r.Key)] != offset {
				return false
			}
			if r.Value == nil {
				delete(p.keyLatest, string(r.Key))
				return false
			}
			return true
		})
		if err != nil {
			p.fail(err)
		} else if dropped > 0 {
			n.logf("compaction removed %d superseded record(s) from %s-%d", dropped, offsetsTopicName, p.index)
		}
	}
}

// ---------------------------------------------------------------- membership

func (n *Node) newMemberID(clientID string) string {
	id := n.rnd.UUID()
	return clientID + "-" + hex.EncodeToString(id[:])
}

// touch restarts a member's session timer: it has been heard from.
func (n *Node) touch(g *group, m *groupMember) {
	if m.timer != nil {
		m.timer.cancelled = true
	}
	m.timer = n.schedule(int64(m.sessionMs)*Millisecond, func() {
		if g.members[m.id] != m {
			return
		}
		if m.joinOp != nil {
			// It is waiting for us to finish a rebalance; that is not silence.
			n.touch(g, m)
			return
		}
		n.logf("group %s: member %s timed out", g.id, m.id)
		n.removeMember(g, m, errUnknownMemberID)
	})
}

func (g *group) maxRebalanceMs() int64 {
	longest := int32(0)
	for _, id := range g.order {
		longest = max(longest, g.members[id].rebalanceMs)
	}
	return int64(longest)
}

// supports reports whether every member of the group, and the candidate protocol
// list, have at least one protocol in common.
func (g *group) supports(candidate []kmsg.JoinGroupRequestProtocol) bool {
	for _, c := range candidate {
		all := true
		for _, id := range g.order {
			all = all && hasProtocol(g.members[id].protocols, c.Name)
		}
		if all {
			return true
		}
	}
	return false
}

func hasProtocol(list []kmsg.JoinGroupRequestProtocol, name string) bool {
	for _, p := range list {
		if p.Name == name {
			return true
		}
	}
	return false
}

func sameProtocols(a, b []kmsg.JoinGroupRequestProtocol) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || string(a[i].Metadata) != string(b[i].Metadata) {
			return false
		}
	}
	return true
}

// selectProtocol picks the assignment protocol as Kafka does: among the protocols
// every member supports, each member votes for the first one on its own list, and
// the most votes win (ties go to the earliest in the first member's list).
func (g *group) selectProtocol() string {
	first := g.members[g.order[0]]
	var candidates []string
	for _, p := range first.protocols {
		all := true
		for _, id := range g.order {
			all = all && hasProtocol(g.members[id].protocols, p.Name)
		}
		if all {
			candidates = append(candidates, p.Name)
		}
	}
	votes := make([]int, len(candidates))
	for _, id := range g.order {
		for _, p := range g.members[id].protocols {
			voted := false
			for i, c := range candidates {
				if c == p.Name {
					votes[i]++
					voted = true
					break
				}
			}
			if voted {
				break
			}
		}
	}
	best := 0
	for i := range candidates {
		if votes[i] > votes[best] {
			best = i
		}
	}
	if len(candidates) == 0 {
		return ""
	}
	return candidates[best]
}

func (m *groupMember) metadataFor(protocol string) []byte {
	for _, p := range m.protocols {
		if p.Name == protocol {
			return p.Metadata
		}
	}
	return []byte{}
}

// prepareRebalance starts collecting JoinGroup requests for a new generation.
func (n *Node) prepareRebalance(g *group) {
	if g.state == groupPreparing {
		return
	}
	if g.state == groupCompleting {
		// Members waiting for an assignment will not get this generation's.
		for _, id := range g.order {
			n.answerSync(g, g.members[id], errRebalanceInProgress)
		}
	}
	wasEmpty := g.state == groupEmpty
	g.state = groupPreparing
	delay := g.maxRebalanceMs()
	if wasEmpty {
		// A brand-new group waits a little for more members before its first
		// assignment, so that it does not rebalance once per member.
		delay = n.cfg.GroupInitialRebalanceDelayMs
		g.holdForDelay = delay > 0
	}
	if g.timer != nil {
		g.timer.cancelled = true
	}
	g.timer = n.schedule(delay*Millisecond, func() {
		g.holdForDelay = false
		n.completeJoin(g)
	})
}

// maybeCompleteJoin finishes the rebalance as soon as every member has rejoined.
func (n *Node) maybeCompleteJoin(g *group) {
	if g.state != groupPreparing || g.holdForDelay {
		return
	}
	for _, id := range g.order {
		if g.members[id].joinOp == nil {
			return
		}
	}
	n.completeJoin(g)
}

// completeJoin ends the join phase: members that did not rejoin are out, the
// generation advances, and every member that did rejoin gets its JoinGroup answer.
func (n *Node) completeJoin(g *group) {
	if g.state != groupPreparing {
		return
	}
	if g.timer != nil {
		g.timer.cancelled = true
	}
	g.holdForDelay = false
	var kept []string
	for _, id := range g.order {
		m := g.members[id]
		if m.joinOp != nil {
			kept = append(kept, id)
			continue
		}
		if m.timer != nil {
			m.timer.cancelled = true
		}
		delete(g.members, id)
	}
	g.order = kept
	g.generation++
	if len(g.order) == 0 {
		g.state, g.protocol, g.leader = groupEmpty, "", ""
		n.writeGroupMetadata(g, func(int16) {})
		return
	}
	g.protocolType = g.members[g.order[0]].joinOp.req.Body.(*kmsg.JoinGroupRequest).ProtocolType
	g.protocol = g.selectProtocol()
	if g.members[g.leader] == nil {
		g.leader = g.order[0]
	}
	g.state = groupCompleting
	for _, id := range g.order {
		m := g.members[id]
		op := m.joinOp
		m.joinOp, m.assignment, m.synced = nil, nil, false
		n.finish(op, n.joinResponse(g, m, op.req.Version))
		n.touch(g, m)
	}
	// The leader must now hand in the assignment, and everyone must fetch theirs.
	generation := g.generation
	g.timer = n.schedule(g.maxRebalanceMs()*Millisecond, func() {
		if g.state != groupCompleting || g.generation != generation {
			return
		}
		for _, id := range append([]string(nil), g.order...) {
			if m := g.members[id]; m != nil && !m.synced {
				n.logf("group %s: member %s did not sync in time", g.id, m.id)
				n.dropMember(g, m, errUnknownMemberID)
			}
		}
		n.prepareRebalance(g)
		n.maybeCompleteJoin(g)
	})
}

func (n *Node) joinResponse(g *group, m *groupMember, version int16) *kmsg.JoinGroupResponse {
	resp := &kmsg.JoinGroupResponse{}
	resp.SetDefaults()
	resp.GenerationId, resp.Leader, resp.MemberId = g.generation, g.leader, m.id
	resp.ProtocolType, resp.ProtocolName = kmsg.Str(g.protocolType), kmsg.Str(g.protocol)
	resp.Members = []kmsg.JoinGroupResponseMember{}
	if m.id == g.leader {
		for _, id := range g.order {
			o := g.members[id]
			resp.Members = append(resp.Members, kmsg.JoinGroupResponseMember{MemberId: o.id, GroupInstanceId: o.instanceID, Metadata: o.metadataFor(g.protocol)})
		}
	}
	return resp
}

func joinError(version int16, code int16, memberID string) *kmsg.JoinGroupResponse {
	resp := &kmsg.JoinGroupResponse{}
	resp.SetDefaults()
	resp.ErrorCode, resp.GenerationId, resp.MemberId = code, -1, memberID
	resp.Members = []kmsg.JoinGroupResponseMember{}
	if version < 7 {
		resp.ProtocolName = kmsg.Str("") // not nullable before v7
	} else {
		resp.ProtocolName = nil
	}
	resp.ProtocolType = nil
	return resp
}

// answerSync answers a member's parked SyncGroup, if it has one.
func (n *Node) answerSync(g *group, m *groupMember, code int16) {
	if m.syncOp == nil {
		return
	}
	op := m.syncOp
	m.syncOp = nil
	resp := &kmsg.SyncGroupResponse{}
	resp.SetDefaults()
	resp.ErrorCode, resp.Assignment = code, []byte{}
	if code == errNone {
		resp.Assignment = m.assignment
		if resp.Assignment == nil {
			resp.Assignment = []byte{}
		}
		resp.ProtocolType, resp.ProtocolName = kmsg.Str(g.protocolType), kmsg.Str(g.protocol)
	}
	n.finish(op, resp)
}

// dropMember removes a member, answering anything it had parked with code.
func (n *Node) dropMember(g *group, m *groupMember, code int16) {
	if g.members[m.id] != m {
		return
	}
	if m.timer != nil {
		m.timer.cancelled = true
	}
	if m.joinOp != nil {
		n.finish(m.joinOp, joinError(m.joinOp.req.Version, code, m.id))
		m.joinOp = nil
	}
	n.answerSync(g, m, code)
	delete(g.members, m.id)
	for i, id := range g.order {
		if id == m.id {
			g.order = append(g.order[:i:i], g.order[i+1:]...)
			break
		}
	}
}

// removeMember removes a member (it left, or fell silent) and rebalances what is left.
func (n *Node) removeMember(g *group, m *groupMember, code int16) {
	n.dropMember(g, m, code)
	if g.state == groupStable || g.state == groupCompleting {
		n.prepareRebalance(g)
	}
	n.maybeCompleteJoin(g)
}

// writeGroupMetadata records the group's generation, members and assignments.
func (n *Node) writeGroupMetadata(g *group, done func(code int16)) {
	v := &kmsg.GroupMetadataValue{ProtocolType: g.protocolType, Generation: g.generation, CurrentStateTimestamp: n.now.Wall,
		Members: []kmsg.GroupMetadataValueMemberMetadata{}}
	if g.protocol != "" {
		v.Protocol = kmsg.Str(g.protocol)
	}
	if g.leader != "" {
		v.Leader = kmsg.Str(g.leader)
	}
	for _, id := range g.order {
		m := g.members[id]
		assignment := m.assignment
		if assignment == nil {
			assignment = []byte{}
		}
		v.Members = append(v.Members, kmsg.GroupMetadataValueMemberMetadata{MemberId: m.id, GroupInstanceId: m.instanceID,
			ClientId: m.clientID, ClientHost: "/unknown", RebalanceTimeout: m.rebalanceMs, SessionTimeout: m.sessionMs,
			Subscription: m.metadataFor(g.protocol), Assignment: assignment})
	}
	rec := record.SimpleRecord{Key: coordKey(coordGroupMetadata, &kmsg.GroupMetadataKey{Group: g.id}),
		Value: coordValue(groupMetadataValueVersion, v)}
	if g.part == nil {
		g.part = n.groupPartition(g.id)
	}
	n.appendCoordinator(g.part, []record.SimpleRecord{rec}, done)
}

// sortedOffsets returns a group's committed offsets in (topic, partition) order.
func (g *group) sortedOffsets() []topicPartition {
	keys := make([]topicPartition, 0, len(g.offsets))
	for tp := range g.offsets { // detlint:ordered sorted below
		keys = append(keys, tp)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].topic != keys[j].topic {
			return keys[i].topic < keys[j].topic
		}
		return keys[i].partition < keys[j].partition
	})
	return keys
}
