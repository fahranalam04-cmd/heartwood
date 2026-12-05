package core

import (
	"sort"

	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// hold registers a request that will be answered later among its connection's
// outstanding requests, with no deadline of its own (the group's timers decide), so
// that it is dropped if the connection goes away.
func (n *Node) hold(op *pendingOp) {
	ops := n.conns[op.req.Conn]
	for _, x := range ops {
		if x == op {
			return
		}
	}
	n.conns[op.req.Conn] = append(ops, op)
}

// drop forgets a request that has been answered.
func (n *Node) drop(op *pendingOp) {
	ops := n.conns[op.req.Conn]
	for i, x := range ops {
		if x == op {
			if len(ops) == 1 {
				delete(n.conns, op.req.Conn)
			} else {
				n.conns[op.req.Conn] = append(ops[:i:i], ops[i+1:]...)
			}
			return
		}
	}
}

// withCoordinator runs then once the offsets topic exists and if this node
// coordinates the group; otherwise the request is answered by fail.
func (n *Node) withCoordinator(op *pendingOp, groupID string, fail func(code int16), then func()) {
	n.hold(op)
	n.ensureOffsetsTopic(func(code int16) {
		if op.done {
			return
		}
		if code == errNone {
			code = n.coordinatorCheck(groupID)
		} else {
			code = errCoordinatorNotAvailable
		}
		if code != errNone {
			fail(code)
			return
		}
		then()
	})
}

// ---------------------------------------------------------------- JoinGroup

func (n *Node) handleJoinGroup(req *Request) {
	body := req.Body.(*kmsg.JoinGroupRequest)
	op := &pendingOp{n: n, req: req}
	fail := func(code int16) { n.finish(op, joinError(req.Version, code, body.MemberId)) }
	n.withCoordinator(op, body.GroupId, fail, func() { n.joinGroup(op, body, fail) })
}

func (n *Node) joinGroup(op *pendingOp, body *kmsg.JoinGroupRequest, fail func(code int16)) {
	req := op.req
	switch {
	case body.GroupId == "":
		fail(errInvalidGroupID)
		return
	case int64(body.SessionTimeoutMs) < n.cfg.GroupMinSessionMs || int64(body.SessionTimeoutMs) > n.cfg.GroupMaxSessionMs:
		fail(errInvalidSessionTimeout)
		return
	case len(body.Protocols) == 0 || body.ProtocolType == "":
		fail(errInconsistentGroupProtocol)
		return
	}
	g := n.group(body.GroupId, body.MemberId == "")
	if g == nil {
		fail(errUnknownMemberID)
		return
	}
	if len(g.order) > 0 && (g.protocolType != body.ProtocolType || !g.supports(body.Protocols)) {
		fail(errInconsistentGroupProtocol)
		return
	}
	admit := func(id string) {
		m := &groupMember{id: id, instanceID: body.GroupInstanceId, clientID: req.ClientID}
		g.members[id] = m
		g.order = append(g.order, id)
		n.updateMember(g, m, body, op)
		n.prepareRebalance(g)
	}
	switch m := g.members[body.MemberId]; {
	case body.MemberId == "":
		// KIP-394 (every served version has it): a new member is first told its
		// id and asked to join again with it, so that a client that never hears
		// the answer leaves nothing behind.
		id := n.newMemberID(req.ClientID)
		g.pending[id] = n.schedule(int64(body.SessionTimeoutMs)*Millisecond, func() { delete(g.pending, id) })
		n.finish(op, joinError(req.Version, errMemberIDRequired, id))
		return
	case g.pending[body.MemberId] != nil:
		g.pending[body.MemberId].cancelled = true
		delete(g.pending, body.MemberId)
		admit(body.MemberId)
	case m == nil:
		fail(errUnknownMemberID)
		return
	case g.state == groupPreparing:
		n.updateMember(g, m, body, op)
	case g.state == groupCompleting && sameProtocols(m.protocols, body.Protocols):
		// It did not hear the answer to its JoinGroup; say it again.
		n.finish(op, n.joinResponse(g, m, req.Version))
		return
	case g.state == groupStable && m.id != g.leader && sameProtocols(m.protocols, body.Protocols):
		// A follower rejoining with nothing changed does not disturb the group.
		n.finish(op, n.joinResponse(g, m, req.Version))
		return
	default:
		// The leader rejoined, or a member's subscription changed: rebalance.
		n.updateMember(g, m, body, op)
		n.prepareRebalance(g)
	}
	n.maybeCompleteJoin(g)
}

// updateMember records a member's latest JoinGroup and parks its response.
func (n *Node) updateMember(g *group, m *groupMember, body *kmsg.JoinGroupRequest, op *pendingOp) {
	if m.joinOp != nil && m.joinOp != op {
		// A newer JoinGroup from the same member replaces the one parked before.
		n.finish(m.joinOp, joinError(m.joinOp.req.Version, errUnknownMemberID, m.id))
	}
	m.sessionMs, m.rebalanceMs = body.SessionTimeoutMs, body.RebalanceTimeoutMs
	if m.rebalanceMs <= 0 {
		m.rebalanceMs = m.sessionMs
	}
	m.protocols, m.joinOp = body.Protocols, op
	g.protocolType = body.ProtocolType
	n.hold(op)
	n.touch(g, m)
}

// findMember applies the checks every request from a group member shares.
func (n *Node) findMember(groupID, memberID string, generation int32) (*group, *groupMember, int16) {
	g := n.group(groupID, false)
	if g == nil {
		return nil, nil, errUnknownMemberID
	}
	m := g.members[memberID]
	switch {
	case m == nil:
		return g, nil, errUnknownMemberID
	case generation != g.generation:
		return g, m, errIllegalGeneration
	}
	return g, m, errNone
}

// ---------------------------------------------------------------- SyncGroup

func (n *Node) handleSyncGroup(req *Request) {
	body := req.Body.(*kmsg.SyncGroupRequest)
	op := &pendingOp{n: n, req: req}
	fail := func(code int16) {
		resp := &kmsg.SyncGroupResponse{}
		resp.SetDefaults()
		resp.ErrorCode, resp.Assignment = code, []byte{}
		n.finish(op, resp)
	}
	if code := n.memberCoordinatorCheck(body.GroupId); code != errNone {
		fail(code)
		return
	}
	g, m, code := n.findMember(body.GroupId, body.MemberId, body.GenerationId)
	switch {
	case code != errNone:
		fail(code)
		return
	case body.ProtocolType != nil && *body.ProtocolType != g.protocolType,
		body.ProtocolName != nil && *body.ProtocolName != g.protocol:
		fail(errInconsistentGroupProtocol)
		return
	}
	n.touch(g, m)
	switch g.state {
	case groupEmpty:
		fail(errUnknownMemberID)
	case groupPreparing:
		fail(errRebalanceInProgress)
	case groupStable:
		m.syncOp = op
		n.answerSync(g, m, errNone)
	case groupCompleting:
		n.answerSync(g, m, errRebalanceInProgress) // an earlier SyncGroup of this member, superseded
		m.syncOp, m.synced = op, true
		n.hold(op)
		if m.id != g.leader {
			return
		}
		// The leader's SyncGroup carries everyone's assignment. Record the
		// generation durably, then hand the assignments out.
		for _, id := range g.order {
			g.members[id].assignment = []byte{}
		}
		for _, a := range body.Assignments {
			if o := g.members[a.MemberId]; o != nil {
				o.assignment = a.Assignment
			}
		}
		generation := g.generation
		n.writeGroupMetadata(g, func(code int16) {
			if g.state != groupCompleting || g.generation != generation {
				return // a new rebalance began; the parked SyncGroups were told so
			}
			if code != errNone {
				for _, id := range g.order {
					n.answerSync(g, g.members[id], code)
				}
				n.prepareRebalance(g)
				return
			}
			if g.timer != nil {
				g.timer.cancelled = true
			}
			g.state = groupStable
			for _, id := range g.order {
				n.answerSync(g, g.members[id], errNone)
			}
		})
	}
}

// ---------------------------------------------------------------- Heartbeat, LeaveGroup

func (n *Node) handleHeartbeat(req *Request) {
	body := req.Body.(*kmsg.HeartbeatRequest)
	resp := &kmsg.HeartbeatResponse{}
	resp.SetDefaults()
	g, m, code := n.findMember(body.GroupId, body.MemberId, body.GenerationId)
	if cc := n.memberCoordinatorCheck(body.GroupId); cc != errNone {
		code = cc
	}
	switch {
	case code != errNone:
		resp.ErrorCode = code
	case g.state == groupEmpty:
		resp.ErrorCode = errUnknownMemberID
	default:
		n.touch(g, m)
		if g.state == groupPreparing {
			// The way a member learns it must rejoin.
			resp.ErrorCode = errRebalanceInProgress
		}
	}
	n.reply(req, resp)
}

func (n *Node) handleLeaveGroup(req *Request) {
	body := req.Body.(*kmsg.LeaveGroupRequest)
	resp := &kmsg.LeaveGroupResponse{}
	resp.SetDefaults()
	members := body.Members
	if req.Version < 3 {
		members = []kmsg.LeaveGroupRequestMemberIdentity{{MemberId: body.MemberId}}
	}
	resp.Members = make([]kmsg.LeaveGroupResponseMemberResponse, len(members))
	g := n.group(body.GroupId, false)
	cc := n.memberCoordinatorCheck(body.GroupId)
	for i, lm := range members {
		out := &resp.Members[i]
		out.MemberId, out.GroupInstanceId = lm.MemberId, lm.GroupInstanceId
		switch {
		case cc != errNone:
			out.ErrorCode = cc
		case g == nil:
			out.ErrorCode = errUnknownMemberID
		case g.pending[lm.MemberId] != nil:
			g.pending[lm.MemberId].cancelled = true
			delete(g.pending, lm.MemberId)
		case g.members[lm.MemberId] == nil:
			out.ErrorCode = errUnknownMemberID
		default:
			n.removeMember(g, g.members[lm.MemberId], errUnknownMemberID)
		}
	}
	if req.Version < 3 {
		resp.ErrorCode = resp.Members[0].ErrorCode
	} else if cc != errNone {
		resp.ErrorCode = cc
	}
	n.reply(req, resp)
}

// memberCoordinatorCheck is coordinatorCheck for requests that never create
// anything. On a single node, a group whose offsets topic does not exist yet has
// no members and no offsets, which the caller reports in its own way, so that is
// not an error. In a cluster the same observation proves nothing: this node's
// metadata image may simply be behind (it restarted, or has not heard of the
// topic yet), and answering "nothing committed" from it was the first bug the
// simulator found (docs/BUILD_NOTES.md, entry 16).
func (n *Node) memberCoordinatorCheck(groupID string) int16 {
	if n.groupPartition(groupID) == nil && len(n.voters) == 1 {
		return errNone
	}
	return n.coordinatorCheck(groupID)
}

// ---------------------------------------------------------------- OffsetCommit

const maxOffsetMetadata = 4096

func (n *Node) handleOffsetCommit(req *Request) {
	body := req.Body.(*kmsg.OffsetCommitRequest)
	op := &pendingOp{n: n, req: req}
	resp := &kmsg.OffsetCommitResponse{}
	resp.SetDefaults()
	resp.Topics = make([]kmsg.OffsetCommitResponseTopic, len(body.Topics))
	for i, t := range body.Topics {
		resp.Topics[i].Name, resp.Topics[i].TopicId = t.Name, t.TopicId
		resp.Topics[i].Partitions = make([]kmsg.OffsetCommitResponsePartition, len(t.Partitions))
		for j, p := range t.Partitions {
			resp.Topics[i].Partitions[j].PartitionIndex = p.PartitionIndex
		}
	}
	failAll := func(code int16) {
		for i := range resp.Topics {
			for j := range resp.Topics[i].Partitions {
				resp.Topics[i].Partitions[j].ErrorCode = code
			}
		}
		n.finish(op, resp)
	}
	n.withCoordinator(op, body.GroupId, failAll, func() {
		g := n.group(body.GroupId, false)
		generation := body.GenerationIdOrMemberEpoch
		switch {
		case body.GroupId == "":
			failAll(errInvalidGroupID)
			return
		case generation < 0 && body.MemberId == "":
			// A commit from outside any group membership (an admin tool, or a
			// consumer with manual assignment). Only an empty group takes those.
			if g != nil && g.state != groupEmpty {
				failAll(errUnknownMemberID)
				return
			}
		case g == nil:
			failAll(errIllegalGeneration)
			return
		default:
			_, m, code := n.findMember(body.GroupId, body.MemberId, generation)
			if code == errNone && g.state == groupCompleting {
				code = errRebalanceInProgress
			}
			if code != errNone {
				failAll(code)
				return
			}
			n.touch(g, m)
		}
		g = n.group(body.GroupId, true)
		type commit struct {
			tp  topicPartition
			val committedOffset
			out *kmsg.OffsetCommitResponsePartition
		}
		var commits []commit
		var recs []record.SimpleRecord
		for i, t := range body.Topics {
			tp := n.meta.byName[t.Name]
			unknown := errUnknownTopicOrPartition
			if req.Version >= 10 {
				tp, unknown = n.meta.byID[t.TopicId], errUnknownTopicID
			}
			for j, p := range t.Partitions {
				out := &resp.Topics[i].Partitions[j]
				meta := ""
				if p.CommittedMetadata != nil {
					meta = *p.CommittedMetadata
				}
				switch {
				case tp == nil:
					out.ErrorCode = unknown
					continue
				case p.PartitionIndex < 0 || int(p.PartitionIndex) >= len(tp.parts):
					out.ErrorCode = errUnknownTopicOrPartition
					continue
				case len(meta) > maxOffsetMetadata:
					out.ErrorCode = errOffsetMetadataTooLarge
					continue
				}
				c := commit{topicPartition{tp.name, p.PartitionIndex},
					committedOffset{p.CommittedOffset, p.CommittedLeaderEpoch, meta, n.now.Wall}, out}
				commits = append(commits, c)
				recs = append(recs, record.SimpleRecord{
					Key: coordKey(coordOffsetCommit, &kmsg.OffsetCommitKey{Group: g.id, Topic: c.tp.topic, Partition: c.tp.partition}),
					Value: coordValue(offsetCommitValueVersion, &kmsg.OffsetCommitValue{Offset: c.val.offset, LeaderEpoch: c.val.leaderEpoch,
						Metadata: c.val.metadata, CommitTimestamp: c.val.timestamp, ExpireTimestamp: -1}),
				})
			}
		}
		if len(recs) == 0 {
			n.finish(op, resp)
			return
		}
		n.appendCoordinator(g.part, recs, func(code int16) {
			for _, c := range commits {
				if code == errNone {
					// Committed: from this moment OffsetFetch returns it.
					g.offsets[c.tp] = c.val
				} else {
					c.out.ErrorCode = code
				}
			}
			n.finish(op, resp)
		})
	})
}

// ---------------------------------------------------------------- OffsetFetch

// handleOffsetFetch answers with committed offsets. In a cluster it is a
// linearizable read: before answering, the coordinator confirms with a quorum that
// it still leads the offsets partition (DESIGN.md 6.5), because a deposed
// coordinator that had not noticed yet could return an offset older than one its
// successor has already acknowledged.
func (n *Node) handleOffsetFetch(req *Request) {
	body := req.Body.(*kmsg.OffsetFetchRequest)
	ids := []string{body.GroupId}
	if req.Version >= 8 {
		ids = ids[:0]
		for _, gr := range body.Groups {
			ids = append(ids, gr.GroupId)
		}
	}
	op := &pendingOp{n: n, req: req}
	codes := make([]int16, len(ids))
	var barriers []*partition
	for i, id := range ids {
		codes[i] = n.memberCoordinatorCheck(id)
		p := n.groupPartition(id)
		if codes[i] != errNone || p == nil || !p.r.multi {
			continue
		}
		seen := false
		for _, b := range barriers {
			seen = seen || b == p
		}
		if !seen {
			barriers = append(barriers, p)
		}
	}
	pending, started := len(barriers), false
	answer := func() { n.finish(op, n.buildOffsetFetch(req, body, codes)) }
	for _, p := range barriers {
		p.readBarrier(func(ok bool) {
			if !ok {
				for i, id := range ids {
					if n.groupPartition(id) == p && codes[i] == errNone {
						codes[i] = errNotCoordinator
					}
				}
			}
			if pending--; pending == 0 && started {
				answer()
			}
		})
	}
	started = true
	if pending == 0 {
		answer()
		return
	}
	n.park(op, 5000, func() {
		for i := range codes {
			if codes[i] == errNone {
				codes[i] = errCoordinatorNotAvailable
			}
		}
		answer()
	})
}

func (n *Node) buildOffsetFetch(req *Request, body *kmsg.OffsetFetchRequest, codes []int16) *kmsg.OffsetFetchResponse {
	resp := &kmsg.OffsetFetchResponse{}
	resp.SetDefaults()
	// one answers for a single group: the listed partitions, or every committed
	// offset when topics is nil.
	type want struct {
		name  string
		id    [16]byte
		parts []int32
	}
	one := func(groupID string, all bool, wants []want) []kmsg.OffsetFetchResponseTopics {
		g := n.group(groupID, false)
		if all {
			wants = nil
			if g != nil {
				for _, tp := range g.sortedOffsets() {
					if len(wants) == 0 || wants[len(wants)-1].name != tp.topic {
						w := want{name: tp.topic}
						if t := n.meta.byName[tp.topic]; t != nil {
							w.id = t.id
						}
						wants = append(wants, w)
					}
					wants[len(wants)-1].parts = append(wants[len(wants)-1].parts, tp.partition)
				}
			}
		}
		out := make([]kmsg.OffsetFetchResponseTopics, len(wants))
		for i, w := range wants {
			out[i].Name, out[i].TopicId = w.name, w.id
			out[i].Partitions = make([]kmsg.OffsetFetchResponsePartitions, len(w.parts))
			for j, p := range w.parts {
				pr := &out[i].Partitions[j]
				pr.SetDefaults()
				pr.PartitionIndex, pr.CommittedOffset, pr.CommittedLeaderEpoch, pr.Metadata = p, -1, -1, kmsg.Str("")
				if req.Version >= 10 && w.name == "" {
					pr.ErrorCode = errUnknownTopicID
					continue
				}
				if g != nil {
					if c, ok := g.offsets[topicPartition{w.name, p}]; ok {
						pr.CommittedOffset, pr.CommittedLeaderEpoch, pr.Metadata = c.offset, c.leaderEpoch, kmsg.Str(c.metadata)
					}
				}
			}
		}
		return out
	}
	if req.Version >= 8 {
		resp.Groups = make([]kmsg.OffsetFetchResponseGroup, len(body.Groups))
		for i, gr := range body.Groups {
			var wants []want
			for _, t := range gr.Topics {
				w := want{name: t.Name, id: t.TopicId, parts: t.PartitionIndexes}
				if req.Version >= 10 {
					w.name = ""
					if tp := n.meta.byID[t.TopicId]; tp != nil {
						w.name = tp.name
					}
				}
				wants = append(wants, w)
			}
			resp.Groups[i].GroupId = gr.GroupId
			if codes[i] != errNone {
				resp.Groups[i].ErrorCode, resp.Groups[i].Topics = codes[i], []kmsg.OffsetFetchResponseTopics{}
				continue
			}
			resp.Groups[i].Topics = one(gr.GroupId, gr.Topics == nil, wants)
		}
	} else if codes[0] != errNone {
		resp.ErrorCode, resp.Topics = codes[0], []kmsg.OffsetFetchResponseTopic{}
	} else {
		var wants []want
		for _, t := range body.Topics {
			wants = append(wants, want{name: t.Name, parts: t.PartitionIndexes})
		}
		topics := one(body.GroupId, body.Topics == nil, wants)
		resp.Topics = make([]kmsg.OffsetFetchResponseTopic, len(topics))
		for i, t := range topics {
			resp.Topics[i].Name = t.Name
			resp.Topics[i].Partitions = make([]kmsg.OffsetFetchResponsePartition, len(t.Partitions))
			for j, p := range t.Partitions {
				resp.Topics[i].Partitions[j] = kmsg.OffsetFetchResponsePartition{PartitionIndex: p.PartitionIndex,
					CommittedOffset: p.CommittedOffset, CommittedLeaderEpoch: p.CommittedLeaderEpoch, Metadata: p.Metadata, ErrorCode: p.ErrorCode}
			}
		}
	}
	return resp
}

// ---------------------------------------------------------------- DescribeGroups, ListGroups

func (n *Node) handleDescribeGroups(req *Request) {
	body := req.Body.(*kmsg.DescribeGroupsRequest)
	resp := &kmsg.DescribeGroupsResponse{}
	resp.SetDefaults()
	resp.Groups = make([]kmsg.DescribeGroupsResponseDescribedGroup, len(body.Groups))
	for i, id := range body.Groups {
		out := &resp.Groups[i]
		out.SetDefaults()
		out.GroupId, out.Members, out.AuthorizedOperations = id, []kmsg.DescribeGroupsResponseDescribedGroupMember{}, noAuthorizedOperations
		g := n.group(id, false)
		if cc := n.memberCoordinatorCheck(id); cc != errNone {
			out.ErrorCode, out.GroupState = cc, ""
			continue
		}
		if g == nil {
			// Kafka describes a group it has never heard of as Dead; from v6 it
			// also says so with an error.
			out.GroupState = "Dead"
			if req.Version >= 6 {
				out.ErrorCode, out.ErrorMessage = errGroupIDNotFound, kmsg.Str("Group "+id+" not found.")
			}
			continue
		}
		out.GroupState, out.ProtocolType, out.ProtocolData = g.state.String(), g.protocolType, g.protocol
		for _, mid := range g.order {
			m := g.members[mid]
			assignment := m.assignment
			if assignment == nil {
				assignment = []byte{}
			}
			out.Members = append(out.Members, kmsg.DescribeGroupsResponseDescribedGroupMember{MemberId: m.id, GroupInstanceId: m.instanceID,
				ClientId: m.clientID, ClientHost: "/unknown", MemberMetadata: m.metadataFor(g.protocol), MemberAssignment: assignment})
		}
	}
	n.reply(req, resp)
}

func (n *Node) handleListGroups(req *Request) {
	body := req.Body.(*kmsg.ListGroupsRequest)
	resp := &kmsg.ListGroupsResponse{}
	resp.SetDefaults()
	resp.Groups = []kmsg.ListGroupsResponseListedGroup{}
	wantType := len(body.TypesFilter) == 0
	for _, t := range body.TypesFilter {
		wantType = wantType || t == "classic" || t == "Classic"
	}
	ids := make([]string, 0, len(n.coord.groups))
	for id := range n.coord.groups { // detlint:ordered sorted below
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		g := n.coord.groups[id]
		if !wantType || (len(body.StatesFilter) > 0 && !contains(body.StatesFilter, g.state.String())) {
			continue
		}
		resp.Groups = append(resp.Groups, kmsg.ListGroupsResponseListedGroup{GroupId: id, ProtocolType: g.protocolType,
			GroupState: g.state.String(), GroupType: "classic"})
	}
	n.reply(req, resp)
}

// ---------------------------------------------------------------- OffsetForLeaderEpoch

// handleOffsetForLeaderEpoch answers the question a consumer asks after it sees a
// new leader epoch (KIP-320): "my last record was in epoch E; where did E end?" If
// the answer is before the consumer's position, its log was truncated and it must
// rewind. Heartwood starts a new epoch on every restart, so clients ask this after
// each one. The epoch table answers it directly.
func (n *Node) handleOffsetForLeaderEpoch(req *Request) {
	body := req.Body.(*kmsg.OffsetForLeaderEpochRequest)
	resp := &kmsg.OffsetForLeaderEpochResponse{}
	resp.SetDefaults()
	resp.Topics = make([]kmsg.OffsetForLeaderEpochResponseOffsetForLeaderTopicResult, len(body.Topics))
	for i, lt := range body.Topics {
		resp.Topics[i].Topic = lt.Topic
		resp.Topics[i].Partitions = make([]kmsg.OffsetForLeaderEpochResponseEpochEndOffset, len(lt.Partitions))
		t := n.meta.byName[lt.Topic]
		for j, lp := range lt.Partitions {
			out := &resp.Topics[i].Partitions[j]
			out.SetDefaults()
			out.Partition, out.LeaderEpoch, out.EndOffset = lp.Partition, -1, -1
			if t == nil || lp.Partition < 0 || int(lp.Partition) >= len(t.parts) {
				out.ErrorCode = errUnknownTopicOrPartition
				continue
			}
			p := t.parts[lp.Partition]
			if p.failed {
				out.ErrorCode = errKafkaStorageError
				continue
			}
			if code := p.checkEpoch(lp.CurrentLeaderEpoch); code != errNone {
				out.ErrorCode = code
				continue
			}
			epoch, end := p.log.EndOffsetFor(lp.LeaderEpoch)
			if end > p.hw {
				end = p.hw // a consumer is never told about anything uncommitted
			}
			out.LeaderEpoch, out.EndOffset = epoch, end
		}
	}
	n.reply(req, resp)
}
