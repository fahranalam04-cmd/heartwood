package core

import (
	"testing"

	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/internal/storage"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// Hand-driven tests of one follower: the peer messages are built by the test, so
// that orders of events the simulator meets only rarely are met every time.

func followerNode(t *testing.T) *Node {
	t.Helper()
	cfg := DefaultConfig()
	cfg.NodeID = 2
	cfg.Peers = []Peer{{ID: 1, Host: "a", Port: 1}, {ID: 2, Host: "b", Port: 1}, {ID: 3, Host: "c", Port: 1}}
	n := New(cfg, storage.NewMemFS())
	if err := n.Start(Time{Mono: 1, Wall: 1}); err != nil {
		t.Fatal(err)
	}
	n.TakeOutputs()
	return n
}

// entries builds count single-record batches at the given offsets and epoch, as a
// leader would send them.
func entries(first, count int, epoch int32) []byte {
	var out []byte
	for i := first; i < first+count; i++ {
		b := record.Build(1, false, []record.SimpleRecord{{Key: []byte{0, 99}, Value: []byte{byte(i)}}})
		record.SetBaseOffset(b, int64(i))
		record.SetLeaderEpoch(b, epoch)
		out = append(out, b...)
	}
	return out
}

func appendResponses(outs []Output) (to []int32, resps []*kmsg.PeerAppendResponse) {
	for _, o := range outs {
		if r, ok := o.Body.(*kmsg.PeerAppendResponse); ok && o.Kind == SendPeer {
			to = append(to, o.Peer)
			resps = append(resps, r)
		}
	}
	return to, resps
}

// A follower echoes the round number of the message it is answering. Round
// counters belong to each leader, so one remembered from an earlier leader must not
// be echoed to a later one: the later leader would take it for an answer to a
// message it has not sent yet, and its read barrier (which waits for answers to
// messages sent after the read arrived) would pass without anyone having answered.
func TestFollowerDoesNotEchoAnEarlierLeadersRound(t *testing.T) {
	n := followerNode(t)
	now := Time{Mono: 2, Wall: 2}
	n.Handle(now, &PeerMessage{From: 1, Msg: &kmsg.PeerAppendRequest{Partition: -1, Term: 1, PrevOffset: 0, PrevEpoch: -1,
		Markers: []kmsg.PeerAppendRequestPeerEpochMarker{{Epoch: 1, Start: 0}}, Round: 500}})
	n.EndBatch(now)
	to, resps := appendResponses(n.TakeOutputs())
	if len(resps) != 1 || to[0] != 1 || !resps[0].Success || resps[0].Round != 500 {
		t.Fatalf("answer to the first leader: to %v, %+v", to, resps)
	}
	now = Time{Mono: 3, Wall: 3}
	n.Handle(now, &PeerMessage{From: 3, Msg: &kmsg.PeerAppendRequest{Partition: -1, Term: 2, PrevOffset: 0, PrevEpoch: 1,
		Markers: []kmsg.PeerAppendRequestPeerEpochMarker{{Epoch: 2, Start: 0}}, Round: 4}})
	n.EndBatch(now)
	to, resps = appendResponses(n.TakeOutputs())
	if len(resps) != 1 || to[0] != 3 || !resps[0].Success || resps[0].Term != 2 {
		t.Fatalf("answer to the second leader: to %v, %+v", to, resps)
	}
	if resps[0].Round != 4 {
		t.Fatalf("the follower answered round %d to a leader whose message was round 4", resps[0].Round)
	}
}

// Two leaders' messages can reach a follower in one batch of events, before its
// answer to the first has been sent. If the second makes it truncate, the answer
// must describe the log as it now is, to the leader it now follows.
func TestFollowerAcknowledgesWhatItHoldsAfterTruncating(t *testing.T) {
	n := followerNode(t)
	now := Time{Mono: 2, Wall: 2}
	n.Handle(now, &PeerMessage{From: 1, Msg: &kmsg.PeerAppendRequest{Partition: -1, Term: 1, PrevOffset: 0, PrevEpoch: -1,
		Markers: []kmsg.PeerAppendRequestPeerEpochMarker{{Epoch: 1, Start: 0}}, Batches: entries(0, 10, 1), NextOffset: 10, Round: 7}})
	// No EndBatch yet: the answer to node 1 is still owed when node 3's message arrives.
	n.Handle(now, &PeerMessage{From: 3, Msg: &kmsg.PeerAppendRequest{Partition: -1, Term: 2, PrevOffset: 5, PrevEpoch: 1,
		Markers: []kmsg.PeerAppendRequestPeerEpochMarker{{Epoch: 2, Start: 5}}, Batches: entries(5, 1, 2), NextOffset: 6, Round: 3}})
	n.EndBatch(now)
	to, resps := appendResponses(n.TakeOutputs())
	if len(resps) != 1 || to[0] != 3 {
		t.Fatalf("want one answer, to node 3; got to %v, %+v", to, resps)
	}
	r := resps[0]
	if !r.Success || r.Term != 2 || r.MatchOffset != 6 || r.MatchEpoch != 2 || r.Round != 3 {
		t.Fatalf("the follower acknowledged (%d, epoch %d) round %d in term %d; its log now ends at (6, epoch 2)", r.MatchOffset, r.MatchEpoch, r.Round, r.Term)
	}
	g := n.Groups()[0]
	if end, epoch := g.Log.LastPosition(); end != 6 || epoch != 2 || n.Stats.Truncations != 1 {
		t.Fatalf("log ends at (%d, epoch %d) after %d truncations", end, epoch, n.Stats.Truncations)
	}
	if len(n.Failures) != 0 {
		t.Fatalf("failures: %v", n.Failures)
	}
}

// A message that arrives twice, or after a later one, must not shorten the log:
// the leader may already have counted what the follower holds.
func TestDuplicateOrOldAppendNeverShortensTheLog(t *testing.T) {
	n := followerNode(t)
	now := Time{Mono: 2, Wall: 2}
	first := &kmsg.PeerAppendRequest{Partition: -1, Term: 1, PrevOffset: 0, PrevEpoch: -1,
		Markers: []kmsg.PeerAppendRequestPeerEpochMarker{{Epoch: 1, Start: 0}}, Batches: entries(0, 4, 1), NextOffset: 4, Round: 1}
	second := &kmsg.PeerAppendRequest{Partition: -1, Term: 1, PrevOffset: 4, PrevEpoch: 1, Batches: entries(4, 6, 1), NextOffset: 10, Round: 2}
	for _, m := range []*kmsg.PeerAppendRequest{first, second, first, second, first} {
		n.Handle(now, &PeerMessage{From: 1, Msg: m})
		n.EndBatch(now)
		if end, _ := n.Groups()[0].Log.LastPosition(); m == first && end != 4 && end != 10 {
			t.Fatalf("log end %d", end)
		}
	}
	_, resps := appendResponses(n.TakeOutputs())
	if end, _ := n.Groups()[0].Log.LastPosition(); end != 10 || n.Stats.Truncations != 0 {
		t.Fatalf("after duplicates the log ends at %d with %d truncations", end, n.Stats.Truncations)
	}
	for _, r := range resps {
		if !r.Success {
			t.Fatalf("a duplicate was refused: %+v", r)
		}
	}
}
