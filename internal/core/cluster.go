package core

import (
	"encoding/base64"
	"sort"

	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// What changes for the rest of the broker when a replica gains or loses the
// leadership of a group, and how nodes that are not the metadata leader get
// things proposed (docs/DESIGN.md 6.5).

// leaderReady runs once per term on the leader, when a commit point of its own
// term exists: everything in its log is committed and it may serve.
func (n *Node) leaderReady(p *partition) {
	switch {
	case p == n.metaPart:
		n.proposeClusterID()
		n.retryIntents()
	case p.topic != nil && p.topic.internal:
		// This node is now the coordinator of the groups in this partition.
		if err := n.loadOffsetsPartition(p); err != nil {
			p.fail(err)
		}
	}
}

// gainedLeadership runs when a replica wins an election, before its marker commits.
func (n *Node) gainedLeadership(p *partition) {}

// lostLeadership runs when a leader steps down. Whatever only a leader may hold
// is dropped; the log is the only thing that survives a change of leader.
func (n *Node) lostLeadership(p *partition) {
	switch {
	case p == n.metaPart:
		waiting := n.meta.waiting
		n.meta.waiting = nil
		for _, w := range waiting {
			w.done(errNotController)
		}
		n.meta.proposedPIDs, n.meta.proposingCluster = 0, false
		n.coord.creating = false
		clear(n.meta.proposedIDs)
	case p.topic != nil && p.topic.internal:
		n.unloadGroups(p)
	}
}

// proposeClusterID gives the cluster its identity: a record proposed by the first
// metadata leader to find the image without one.
func (n *Node) proposeClusterID() {
	if n.clusterID != "" || n.meta.proposingCluster || !n.metaPart.isLeader() {
		return
	}
	n.meta.proposingCluster = true
	id := n.rnd.UUID()
	rec := &kmsg.MetaCluster{ClusterId: base64.RawURLEncoding.EncodeToString(id[:])}
	n.propose(recCluster, rec, func(int16) { n.meta.proposingCluster = false })
}

// controllerID is the metadata leader as far as this node knows, or -1.
func (n *Node) controllerID() int32 { return n.metaPart.leaderID() }

func (n *Node) isController() bool { return n.metaPart.isLeader() }

// ---------------------------------------------------------------- intents

const (
	intentProducerIDs  int8 = 1
	intentOffsetsTopic int8 = 2
)

// sendIntent asks the metadata leader to propose something on this node's behalf.
// Nothing is promised: the sender watches the image and asks again (retryIntents).
func (n *Node) sendIntent(kind int8) {
	m := &kmsg.PeerIntent{Kind: kind, NodeId: n.cfg.NodeID, Boot: int64(n.boots)}
	if n.metaPart.isLeader() {
		n.handleIntent(m)
	} else if l := n.metaPart.r.leader; l >= 0 {
		n.sendPeer(l, m)
	}
}

func (n *Node) handleIntent(m *kmsg.PeerIntent) {
	if !n.metaPart.isLeader() || !n.metaPart.r.ready || n.metaPart.failed {
		if m.NodeId == n.cfg.NodeID && n.metaPart.failed {
			n.failPIDWaiters(errKafkaStorageError)
		}
		return
	}
	switch m.Kind {
	case intentProducerIDs:
		first := max(n.meta.nextProducerID, n.meta.proposedPIDs)
		n.meta.proposedPIDs = first + producerIDBlock
		rec := &kmsg.MetaProducerIds{FirstProducerId: first, Count: producerIDBlock, NodeId: m.NodeId, Boot: m.Boot}
		n.propose(recProducerIDs, rec, func(code int16) {
			if code != errNone && rec.NodeId == n.cfg.NodeID && rec.Boot == int64(n.boots) {
				n.failPIDWaiters(code)
			}
		})
	case intentOffsetsTopic:
		if n.meta.byName[offsetsTopicName] != nil || n.coord.creating {
			return
		}
		n.coord.creating = true
		rec := &kmsg.MetaTopicCreated{Name: offsetsTopicName, TopicId: n.newTopicID(),
			NumPartitions: n.cfg.OffsetsPartitions, ReplicationFactor: int16(len(n.voters))}
		n.propose(recTopicCreated, rec, func(code int16) {
			n.coord.creating = false
			if code != errNone && code != errTopicAlreadyExists {
				n.flushOffsetsWaiters(code)
			}
		})
	}
}

// retryIntents repeats what this node is still waiting for. It runs on the
// heartbeat timer of a cluster node and when a metadata leader becomes ready.
func (n *Node) retryIntents() {
	wait := n.electionBase()
	if a := &n.pids; a.asking && n.now.Mono-a.askedAt >= wait {
		a.askedAt = n.now.Mono
		n.sendIntent(intentProducerIDs)
	}
	if c := &n.coord; len(c.waiting) > 0 {
		switch {
		case n.meta.byName[offsetsTopicName] != nil:
			n.flushOffsetsWaiters(errNone)
		case n.now.Mono-c.firstAsked >= 10*wait:
			// No metadata leader has been reachable for a long time: let the
			// clients find out, they will ask again.
			n.flushOffsetsWaiters(errCoordinatorNotAvailable)
		case n.now.Mono-c.askedAt >= wait:
			c.askedAt = n.now.Mono
			n.sendIntent(intentOffsetsTopic)
		}
	}
}

func (n *Node) flushOffsetsWaiters(code int16) {
	waiting := n.coord.waiting
	n.coord.waiting = nil
	for _, w := range waiting {
		w(code)
	}
}

// ---------------------------------------------------------------- the coordinator

// coordinatorCheck says whether this node may serve requests for a group: it must
// lead the group's offsets partition, with a committed marker and the groups
// replayed from the log.
func (n *Node) coordinatorCheck(groupID string) int16 {
	p := n.groupPartition(groupID)
	switch {
	case p == nil || p.failed || p.deleted:
		return errCoordinatorNotAvailable
	case !p.isLeader():
		return errNotCoordinator
	case !p.r.ready || !p.loaded:
		return errCoordinatorLoadInProgress
	}
	return errNone
}

// unloadGroups forgets every group of an offsets partition this node no longer
// leads. Requests parked on them are told to find the new coordinator.
func (n *Node) unloadGroups(p *partition) {
	p.loaded = false
	p.keyLatest = nil
	var ids []string
	for id, g := range n.coord.groups { // detlint:ordered sorted below
		if g.part == p {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	for _, id := range ids {
		g := n.coord.groups[id]
		if g.timer != nil {
			g.timer.cancelled = true
		}
		for _, mid := range g.order {
			m := g.members[mid]
			if m.timer != nil {
				m.timer.cancelled = true
			}
			if m.joinOp != nil {
				n.finish(m.joinOp, joinError(m.joinOp.req.Version, errNotCoordinator, m.id))
			}
			n.answerSync(g, m, errNotCoordinator)
		}
		pending := make([]string, 0, len(g.pending))
		for mid := range g.pending { // detlint:ordered sorted below
			pending = append(pending, mid)
		}
		sort.Strings(pending)
		for _, mid := range pending {
			g.pending[mid].cancelled = true
		}
		delete(n.coord.groups, id)
	}
}
