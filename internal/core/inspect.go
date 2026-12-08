package core

import (
	"fmt"
	"sort"

	"github.com/fahranalam04-cmd/heartwood/internal/storage"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// GroupInfo is a read-only view of one Raft group on a node, for the simulator's
// checker, tests and (later) the metrics endpoint and console. Nothing in it feeds
// back into the node.
type GroupInfo struct {
	Topic         string // "" for the metadata group
	TopicID       [16]byte
	Partition     int32 // -1 for the metadata group
	Role          string
	Leader        int32 // as this node believes; -1 if unknown
	Term          int32
	Ready         bool // a leader whose marker is committed
	HighWatermark int64
	Failed        bool
	Compacted     bool
	Log           *storage.Log
}

// Name is "topic-partition", or "metadata".
func (g GroupInfo) Name() string {
	if g.Partition < 0 {
		return "metadata"
	}
	return fmt.Sprintf("%s-%d", g.Topic, g.Partition)
}

// Groups lists every Raft group this node holds, the metadata group first, then
// topics in creation order.
func (n *Node) Groups() []GroupInfo {
	var out []GroupInfo
	for _, p := range n.allPartitions() {
		if p == nil || p.log == nil || p.deleted {
			continue
		}
		g := GroupInfo{Partition: -1, Role: p.r.role.String(), Leader: p.leaderID(), Term: p.r.term, Ready: p.r.ready,
			HighWatermark: p.hw, Failed: p.failed, Log: p.log}
		if p.topic != nil {
			g.Topic, g.TopicID, g.Partition, g.Compacted = p.topic.name, p.topic.id, p.index, p.topic.internal
		}
		out = append(out, g)
	}
	return out
}

// GroupView is a read-only view of one consumer group this node coordinates, for
// the metrics endpoint and the console. Nothing in it feeds back into the node.
type GroupView struct {
	ID           string
	State        string
	ProtocolType string
	Protocol     string
	Generation   int32
	Leader       string
	Members      []MemberView // in joining order
	Offsets      []OffsetView // in (topic, partition) order
}

// MemberView is one member of a consumer group.
type MemberView struct {
	ID, ClientID string
}

// OffsetView is one committed offset of a consumer group.
type OffsetView struct {
	Topic     string
	Partition int32
	Offset    int64
}

// ConsumerGroups lists the consumer groups this node coordinates (the groups of
// the offsets partitions it leads, once they are loaded), sorted by id. Another
// node of a cluster coordinates the rest.
func (n *Node) ConsumerGroups() []GroupView {
	ids := make([]string, 0, len(n.coord.groups))
	for id := range n.coord.groups { // detlint:ordered sorted below
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]GroupView, 0, len(ids))
	for _, id := range ids {
		g := n.coord.groups[id]
		if n.coordinatorCheck(id) != errNone {
			continue
		}
		v := GroupView{ID: id, State: g.state.String(), ProtocolType: g.protocolType, Protocol: g.protocol,
			Generation: g.generation, Leader: g.leader}
		for _, mid := range g.order {
			if m := g.members[mid]; m != nil {
				v.Members = append(v.Members, MemberView{ID: m.id, ClientID: m.clientID})
			}
		}
		for _, tp := range g.sortedOffsets() {
			v.Offsets = append(v.Offsets, OffsetView{Topic: tp.topic, Partition: tp.partition, Offset: g.offsets[tp].offset})
		}
		out = append(out, v)
	}
	return out
}

// Voters lists the ids of every node of the cluster, sorted (one id on a single node).
func (n *Node) Voters() []int32 { return append([]int32(nil), n.voters...) }

// Peer message kinds on the wire between nodes: one byte in front of the encoded
// message (version 0 of each; they are Heartwood's own definitions).
const (
	peerVoteRequest byte = iota + 1
	peerVoteResponse
	peerAppendRequest
	peerAppendResponse
	peerIntent
)

// EncodePeer encodes a peer message for the host to carry to another node.
func EncodePeer(m kmsg.Message) []byte {
	var kind byte
	switch m.(type) {
	case *kmsg.PeerVoteRequest:
		kind = peerVoteRequest
	case *kmsg.PeerVoteResponse:
		kind = peerVoteResponse
	case *kmsg.PeerAppendRequest:
		kind = peerAppendRequest
	case *kmsg.PeerAppendResponse:
		kind = peerAppendResponse
	case *kmsg.PeerIntent:
		kind = peerIntent
	default:
		return nil
	}
	w := kmsg.Writer{B: []byte{kind}}
	m.Encode(&w, 0)
	return w.B
}

// DecodePeer is the inverse of EncodePeer. The result does not alias b.
func DecodePeer(b []byte) (kmsg.Message, error) {
	if len(b) == 0 {
		return nil, fmt.Errorf("empty peer message")
	}
	var m kmsg.Message
	switch b[0] {
	case peerVoteRequest:
		m = &kmsg.PeerVoteRequest{}
	case peerVoteResponse:
		m = &kmsg.PeerVoteResponse{}
	case peerAppendRequest:
		m = &kmsg.PeerAppendRequest{}
	case peerAppendResponse:
		m = &kmsg.PeerAppendResponse{}
	case peerIntent:
		m = &kmsg.PeerIntent{}
	default:
		return nil, fmt.Errorf("unknown peer message kind %d", b[0])
	}
	r := kmsg.NewReader(append([]byte(nil), b[1:]...))
	m.Decode(r, 0)
	if err := r.Err(); err != nil {
		return nil, fmt.Errorf("peer message kind %d: %w", b[0], err)
	}
	return m, nil
}
