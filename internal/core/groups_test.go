package core

import (
	"fmt"
	"strings"
	"testing"

	"github.com/fahranalam04-cmd/heartwood/internal/testreport"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

func groupConfig(c *Config) {
	c.GroupInitialRebalanceDelayMs = 0
	c.OffsetsPartitions = 2
}

func joinReq(group, member string, protocols ...string) *kmsg.JoinGroupRequest {
	req := &kmsg.JoinGroupRequest{GroupId: group, SessionTimeoutMs: 10_000, RebalanceTimeoutMs: 30_000, MemberId: member, ProtocolType: "consumer"}
	for _, p := range protocols {
		req.Protocols = append(req.Protocols, kmsg.JoinGroupRequestProtocol{Name: p, Metadata: []byte("sub-" + p)})
	}
	return req
}

// newMemberID does the first half of a KIP-394 join: ask with no id, get one back.
func (h *harness) newMemberID(group string) string {
	h.t.Helper()
	r := call[*kmsg.JoinGroupResponse](h, 9, joinReq(group, "", "range"))
	if r.ErrorCode != errMemberIDRequired || r.MemberId == "" {
		h.t.Fatalf("first JoinGroup: %+v", r)
	}
	return r.MemberId
}

func syncReq(group, member string, generation int32, assignments map[string]string) *kmsg.SyncGroupRequest {
	req := &kmsg.SyncGroupRequest{GroupId: group, GenerationId: generation, MemberId: member,
		ProtocolType: kmsg.Str("consumer"), ProtocolName: kmsg.Str("range")}
	for _, m := range sortedKeys(assignments) {
		req.Assignments = append(req.Assignments, kmsg.SyncGroupRequestAssignment{MemberId: m, Assignment: []byte(assignments[m])})
	}
	return req
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}

func heartbeat(h *harness, group, member string, generation int32) int16 {
	return call[*kmsg.HeartbeatResponse](h, 4, &kmsg.HeartbeatRequest{GroupId: group, GenerationId: generation, MemberId: member}).ErrorCode
}

func commitReq(group, member string, generation int32, topic string, partition int32, offset int64) *kmsg.OffsetCommitRequest {
	return &kmsg.OffsetCommitRequest{GroupId: group, GenerationIdOrMemberEpoch: generation, MemberId: member,
		Topics: []kmsg.OffsetCommitRequestTopic{{Name: topic, Partitions: []kmsg.OffsetCommitRequestPartition{
			{PartitionIndex: partition, CommittedOffset: offset, CommittedLeaderEpoch: -1, CommittedMetadata: kmsg.Str("m")}}}}}
}

func (h *harness) commit(group, topic string, partition int32, offset int64) int16 {
	h.t.Helper()
	return call[*kmsg.OffsetCommitResponse](h, 8, commitReq(group, "", -1, topic, partition, offset)).Topics[0].Partitions[0].ErrorCode
}

func (h *harness) committed(group, topic string, partition int32) int64 {
	h.t.Helper()
	req := &kmsg.OffsetFetchRequest{GroupId: group, Topics: []kmsg.OffsetFetchRequestTopic{{Name: topic, PartitionIndexes: []int32{partition}}}}
	r := call[*kmsg.OffsetFetchResponse](h, 7, req)
	if r.ErrorCode != 0 || r.Topics[0].Partitions[0].ErrorCode != 0 {
		h.t.Fatalf("OffsetFetch: %+v", r)
	}
	return r.Topics[0].Partitions[0].CommittedOffset
}

func TestCommittedOffsets(t *testing.T) {
	h := newHarness(t, groupConfig)
	id := h.mustCreate("t", 3)
	if got := h.committed("g", "t", 0); got != -1 {
		t.Fatalf("offset of a group that never committed: %d", got)
	}
	// The commit is answered only once its record is committed, and only then visible.
	c := h.send(1, 8, commitReq("g", "", -1, "t", 0, 42))
	h.send(2, 7, &kmsg.OffsetFetchRequest{GroupId: "g", Topics: []kmsg.OffsetFetchRequestTopic{{Name: "t", PartitionIndexes: []int32{0}}}})
	early := h.take()
	if len(early) != 1 || early[0].body.(*kmsg.OffsetFetchResponse).Topics[0].Partitions[0].CommittedOffset != -1 {
		t.Fatalf("before the commit was durable: %+v", early)
	}
	if out := h.end(); len(out) != 1 || out[0].corr != c || out[0].body.(*kmsg.OffsetCommitResponse).Topics[0].Partitions[0].ErrorCode != 0 {
		t.Fatalf("commit response: %+v", out)
	}
	if got := h.committed("g", "t", 0); got != 42 {
		t.Fatalf("committed offset %d, want 42", got)
	}
	h.commit("g", "t", 0, 57)
	h.commit("g", "t", 2, 9)
	h.commit("other", "t", 0, 1)
	// Rejections.
	if code := h.commit("g", "nope", 0, 1); code != errUnknownTopicOrPartition {
		t.Errorf("commit for an unknown topic: %d", code)
	}
	if code := h.commit("g", "t", 7, 1); code != errUnknownTopicOrPartition {
		t.Errorf("commit for an unknown partition: %d", code)
	}
	long := commitReq("g", "", -1, "t", 1, 5)
	long.Topics[0].Partitions[0].CommittedMetadata = kmsg.Str(strings.Repeat("x", 5000))
	if code := call[*kmsg.OffsetCommitResponse](h, 8, long).Topics[0].Partitions[0].ErrorCode; code != errOffsetMetadataTooLarge {
		t.Errorf("oversized metadata: %d", code)
	}
	if code := call[*kmsg.OffsetCommitResponse](h, 8, commitReq("g", "ghost", 3, "t", 0, 1)).Topics[0].Partitions[0].ErrorCode; code != errUnknownMemberID && code != errIllegalGeneration {
		t.Errorf("commit from a member the group does not have: %d", code)
	}
	check := func(what string) {
		t.Helper()
		if a, b, c, d := h.committed("g", "t", 0), h.committed("g", "t", 2), h.committed("g", "t", 1), h.committed("other", "t", 0); a != 57 || b != 9 || c != -1 || d != 1 {
			t.Fatalf("%s: offsets %d %d %d %d, want 57 9 -1 1", what, a, b, c, d)
		}
		// Every offset of a group (null topic list), by name and, at v10, by topic id.
		all := call[*kmsg.OffsetFetchResponse](h, 8, &kmsg.OffsetFetchRequest{Groups: []kmsg.OffsetFetchRequestGroup{{GroupId: "g"}, {GroupId: "nobody"}}})
		if len(all.Groups) != 2 || len(all.Groups[0].Topics) != 1 || len(all.Groups[0].Topics[0].Partitions) != 2 ||
			all.Groups[0].Topics[0].Partitions[1].CommittedOffset != 9 || len(all.Groups[1].Topics) != 0 {
			t.Fatalf("%s: fetch of all offsets: %+v", what, all.Groups)
		}
		byID := call[*kmsg.OffsetFetchResponse](h, 10, &kmsg.OffsetFetchRequest{Groups: []kmsg.OffsetFetchRequestGroup{{GroupId: "g", MemberEpoch: -1,
			Topics: []kmsg.OffsetFetchRequestTopics{{TopicId: id, PartitionIndexes: []int32{0}}, {TopicId: [16]byte{1}, PartitionIndexes: []int32{0}}}}}})
		ts := byID.Groups[0].Topics
		if ts[0].TopicId != id || ts[0].Partitions[0].CommittedOffset != 57 || ts[1].Partitions[0].ErrorCode != errUnknownTopicID {
			t.Fatalf("%s: fetch by topic id: %+v", what, ts)
		}
	}
	check("live")
	h.restart()
	check("after a clean restart")
	h.crash(3, true)
	check("after a crash")
	// A commit by topic id (v10).
	byID := &kmsg.OffsetCommitRequest{GroupId: "g", GenerationIdOrMemberEpoch: -1, Topics: []kmsg.OffsetCommitRequestTopic{
		{TopicId: id, Partitions: []kmsg.OffsetCommitRequestPartition{{PartitionIndex: 1, CommittedOffset: 77, CommittedLeaderEpoch: -1}}},
		{TopicId: [16]byte{9}, Partitions: []kmsg.OffsetCommitRequestPartition{{PartitionIndex: 0, CommittedOffset: 1}}}}}
	r := call[*kmsg.OffsetCommitResponse](h, 10, byID)
	if r.Topics[0].Partitions[0].ErrorCode != 0 || r.Topics[1].Partitions[0].ErrorCode != errUnknownTopicID || h.committed("g", "t", 1) != 77 {
		t.Fatalf("commit by topic id: %+v", r.Topics)
	}
	// The offsets topic is the broker's: visible as internal, closed to clients.
	md := call[*kmsg.MetadataResponse](h, 12, &kmsg.MetadataRequest{})
	internal := 0
	for _, mt := range md.Topics {
		if *mt.Name == offsetsTopicName && mt.IsInternal && len(mt.Partitions) == 2 {
			internal++
		}
	}
	if internal != 1 {
		t.Fatalf("metadata does not list the offsets topic as internal: %+v", md.Topics)
	}
	if pr := h.produce(offsetsTopicName, 0, testBatch("x", 1, 1)); pr.ErrorCode != errInvalidTopic {
		t.Errorf("client produce to the offsets topic: %d", pr.ErrorCode)
	}
	del := call[*kmsg.DeleteTopicsResponse](h, 5, &kmsg.DeleteTopicsRequest{TopicNames: []string{offsetsTopicName}, TimeoutMs: 100})
	if del.Responses[0].ErrorCode != errInvalidTopic {
		t.Errorf("deleting the offsets topic: %d", del.Responses[0].ErrorCode)
	}
}

func TestGroupRebalanceLifecycle(t *testing.T) {
	h := newHarness(t, groupConfig)
	h.mustCreate("t", 2)
	const g = "grp"
	// --- one member
	a := h.newMemberID(g)
	j := call[*kmsg.JoinGroupResponse](h, 9, joinReq(g, a, "range", "roundrobin"))
	if j.ErrorCode != 0 || j.GenerationId != 1 || j.Leader != a || j.MemberId != a || *j.ProtocolName != "range" || len(j.Members) != 1 || string(j.Members[0].Metadata) != "sub-range" {
		t.Fatalf("first join: %+v", j)
	}
	if code := heartbeat(h, g, a, 1); code != 0 {
		t.Fatalf("heartbeat before sync: %d", code)
	}
	s := call[*kmsg.SyncGroupResponse](h, 5, syncReq(g, a, 1, map[string]string{a: "a owns everything"}))
	if s.ErrorCode != 0 || string(s.Assignment) != "a owns everything" {
		t.Fatalf("leader sync: %+v", s)
	}
	if code := heartbeat(h, g, a, 1); code != 0 {
		t.Fatalf("heartbeat in a stable group: %d", code)
	}
	for what, want := range map[string]int16{"wrong generation": errIllegalGeneration, "unknown member": errUnknownMemberID} {
		gen, member := int32(1), a
		if what == "wrong generation" {
			gen = 7
		} else {
			member = "stranger"
		}
		if code := heartbeat(h, g, member, gen); code != want {
			t.Errorf("heartbeat with %s: %d, want %d", what, code, want)
		}
	}
	if code := call[*kmsg.OffsetCommitResponse](h, 8, commitReq(g, a, 1, "t", 0, 5)).Topics[0].Partitions[0].ErrorCode; code != 0 {
		t.Fatalf("member commit: %d", code)
	}
	if code := call[*kmsg.OffsetCommitResponse](h, 8, commitReq(g, a, 9, "t", 0, 6)).Topics[0].Partitions[0].ErrorCode; code != errIllegalGeneration {
		t.Fatalf("commit with a stale generation: %d", code)
	}
	if code := h.commit(g, "t", 0, 6); code != errUnknownMemberID {
		t.Fatalf("a commit from outside a live group must be refused, got %d", code)
	}
	// --- a second member joins: the group rebalances
	b := h.newMemberID(g)
	jb := h.send(2, 9, joinReq(g, b, "range"))
	if out := h.end(); len(out) != 0 {
		t.Fatalf("the newcomer was answered before the existing member rejoined: %+v", out)
	}
	if code := heartbeat(h, g, a, 1); code != errRebalanceInProgress {
		t.Fatalf("heartbeat during a rebalance: %d, want REBALANCE_IN_PROGRESS", code)
	}
	if r := call[*kmsg.SyncGroupResponse](h, 5, syncReq(g, a, 1, nil)); r.ErrorCode != errRebalanceInProgress {
		t.Fatalf("sync during a rebalance: %d", r.ErrorCode)
	}
	ja := h.send(1, 9, joinReq(g, a, "range", "roundrobin"))
	joins := map[int32]*kmsg.JoinGroupResponse{}
	for _, r := range h.end() {
		joins[r.corr] = r.body.(*kmsg.JoinGroupResponse)
	}
	if len(joins) != 2 || joins[ja].GenerationId != 2 || joins[jb].GenerationId != 2 || joins[ja].Leader != a || len(joins[ja].Members) != 2 || len(joins[jb].Members) != 0 {
		t.Fatalf("joins after the rebalance: %+v / %+v", joins[ja], joins[jb])
	}
	// The follower syncs first and waits; the leader's sync releases both.
	sb := h.send(2, 5, syncReq(g, b, 2, nil))
	if out := h.end(); len(out) != 0 {
		t.Fatalf("the follower got an assignment before the leader supplied one: %+v", out)
	}
	sa := h.send(1, 5, syncReq(g, a, 2, map[string]string{a: "p0", b: "p1"}))
	if out := h.take(); len(out) != 0 {
		t.Fatalf("assignments went out before the generation was durable: %+v", out)
	}
	syncs := map[int32]string{}
	for _, r := range h.end() {
		syncs[r.corr] = string(r.body.(*kmsg.SyncGroupResponse).Assignment)
	}
	if syncs[sa] != "p0" || syncs[sb] != "p1" {
		t.Fatalf("assignments: %v", syncs)
	}
	desc := call[*kmsg.DescribeGroupsResponse](h, 6, &kmsg.DescribeGroupsRequest{Groups: []string{g, "missing"}})
	if d := desc.Groups[0]; d.GroupState != "Stable" || d.ProtocolData != "range" || len(d.Members) != 2 || string(d.Members[1].MemberAssignment) != "p1" {
		t.Fatalf("describe: %+v", d)
	}
	if desc.Groups[1].ErrorCode != errGroupIDNotFound {
		t.Fatalf("describe of a missing group: %+v", desc.Groups[1])
	}
	list := call[*kmsg.ListGroupsResponse](h, 5, &kmsg.ListGroupsRequest{StatesFilter: []string{"Stable"}})
	if len(list.Groups) != 1 || list.Groups[0].GroupId != g || list.Groups[0].GroupType != "classic" {
		t.Fatalf("list groups: %+v", list.Groups)
	}
	// --- a restart: the generation, the members and their assignments come back
	h.restart()
	if code := heartbeat(h, g, b, 2); code != 0 {
		t.Fatalf("heartbeat after a restart: %d (the group should have been restored as it was)", code)
	}
	if r := call[*kmsg.SyncGroupResponse](h, 5, syncReq(g, b, 2, nil)); r.ErrorCode != 0 || string(r.Assignment) != "p1" {
		t.Fatalf("assignment after a restart: %+v", r)
	}
	// --- one leaves: the other must rejoin, and then owns the group alone
	leave := call[*kmsg.LeaveGroupResponse](h, 5, &kmsg.LeaveGroupRequest{GroupId: g, Members: []kmsg.LeaveGroupRequestMemberIdentity{{MemberId: a}, {MemberId: "stranger"}}})
	if leave.Members[0].ErrorCode != 0 || leave.Members[1].ErrorCode != errUnknownMemberID {
		t.Fatalf("leave: %+v", leave.Members)
	}
	if code := heartbeat(h, g, b, 2); code != errRebalanceInProgress {
		t.Fatalf("heartbeat after another member left: %d", code)
	}
	j = call[*kmsg.JoinGroupResponse](h, 9, joinReq(g, b, "range"))
	if j.ErrorCode != 0 || j.GenerationId != 3 || j.Leader != b || len(j.Members) != 1 {
		t.Fatalf("rejoin after a leave: %+v", j)
	}
	call[*kmsg.SyncGroupResponse](h, 5, syncReq(g, b, 3, map[string]string{b: "all"}))
	// --- silence: the session times out and the group empties
	h.advance(9_000)
	if code := heartbeat(h, g, b, 3); code != 0 {
		t.Fatalf("heartbeat within the session timeout: %d", code)
	}
	h.advance(10_001)
	h.tick()
	if code := heartbeat(h, g, b, 3); code != errUnknownMemberID {
		t.Fatalf("heartbeat after the session timed out: %d", code)
	}
	if d := call[*kmsg.DescribeGroupsResponse](h, 6, &kmsg.DescribeGroupsRequest{Groups: []string{g}}).Groups[0]; d.GroupState != "Empty" || len(d.Members) != 0 {
		t.Fatalf("group after everyone is gone: %+v", d)
	}
	// Offsets outlive the members, and an empty group takes outside commits again.
	if got := h.committed(g, "t", 0); got != 5 {
		t.Fatalf("committed offset after the group emptied: %d", got)
	}
	if code := h.commit(g, "t", 0, 6); code != 0 {
		t.Fatalf("outside commit to an empty group: %d", code)
	}
	h.restart()
	if d := call[*kmsg.DescribeGroupsResponse](h, 6, &kmsg.DescribeGroupsRequest{Groups: []string{g}}).Groups[0]; d.GroupState != "Empty" {
		t.Fatalf("empty group after a restart: %+v", d)
	}
	for _, p := range h.n.allPartitions() {
		if len(p.commitWaits) != 0 || len(p.produceWaits) != 0 {
			t.Fatalf("waiters left behind on %s", p.dir)
		}
	}
}

func TestGroupJoinRejections(t *testing.T) {
	h := newHarness(t, groupConfig)
	cases := []struct {
		what string
		req  *kmsg.JoinGroupRequest
		want int16
	}{
		{"empty group id", joinReq("", "", "range"), errInvalidGroupID},
		{"no protocols", joinReq("g", ""), errInconsistentGroupProtocol},
		{"unknown member id", joinReq("g", "made-up", "range"), errUnknownMemberID},
	}
	short := joinReq("g", "", "range")
	short.SessionTimeoutMs = 10
	cases = append(cases, struct {
		what string
		req  *kmsg.JoinGroupRequest
		want int16
	}{"session timeout below the minimum", short, errInvalidSessionTimeout})
	for _, c := range cases {
		if r := call[*kmsg.JoinGroupResponse](h, 9, c.req); r.ErrorCode != c.want {
			t.Errorf("%s: %d, want %d", c.what, r.ErrorCode, c.want)
		}
	}
	a := h.newMemberID("g")
	call[*kmsg.JoinGroupResponse](h, 9, joinReq("g", a, "range"))
	b := h.newMemberID("g")
	if r := call[*kmsg.JoinGroupResponse](h, 9, joinReq("g", b, "sticky")); r.ErrorCode != errInconsistentGroupProtocol {
		t.Errorf("a member sharing no protocol with the group: %d", r.ErrorCode)
	}
	// Before v4 a new member is admitted at once, with a generated id.
	if r := call[*kmsg.JoinGroupResponse](h, 5, joinReq("old-style", "", "range")); r.ErrorCode != 0 || r.MemberId == "" || r.GenerationId != 1 {
		// (v5 is the lowest served version and already uses the two-step join.)
		if r.ErrorCode != errMemberIDRequired {
			t.Errorf("v5 join with no member id: %+v", r)
		}
	}
}

func TestInitialRebalanceDelayGathersMembers(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.GroupInitialRebalanceDelayMs = 3000; c.OffsetsPartitions = 1 })
	a, b := h.newMemberID("g"), h.newMemberID("g")
	h.send(1, 9, joinReq("g", a, "range"))
	if out := h.end(); len(out) != 0 {
		t.Fatalf("a new group answered its first member without waiting: %+v", out)
	}
	h.advance(1000)
	h.send(2, 9, joinReq("g", b, "range"))
	if out := h.end(); len(out) != 0 {
		t.Fatalf("answered before the delay was over: %+v", out)
	}
	h.advance(2000)
	out := h.tick()
	if len(out) != 2 || out[0].body.(*kmsg.JoinGroupResponse).GenerationId != 1 || out[1].body.(*kmsg.JoinGroupResponse).GenerationId != 1 {
		t.Fatalf("after the delay both members should be in generation 1: %+v", out)
	}
}

// TestLeaderThatNeverSyncsIsRemoved: after a join completes, the leader must hand
// in the assignment. If it stays alive (it heartbeats) but never does, the group
// must not wait for ever: at the rebalance timeout it is dropped and the others
// are sent back to rejoin.
func TestLeaderThatNeverSyncsIsRemoved(t *testing.T) {
	h := newHarness(t, groupConfig)
	a := h.newMemberID("g")
	call[*kmsg.JoinGroupResponse](h, 9, joinReq("g", a, "range"))
	call[*kmsg.SyncGroupResponse](h, 5, syncReq("g", a, 1, map[string]string{a: "x"}))
	b := h.newMemberID("g")
	h.send(2, 9, joinReq("g", b, "range"))
	h.send(1, 9, joinReq("g", a, "range"))
	if out := h.end(); len(out) != 2 {
		t.Fatalf("joins: %+v", out)
	}
	sb := h.send(2, 5, syncReq("g", b, 2, nil)) // parked: b is not the leader
	h.end()
	var answered []reply
	for elapsed := 0; elapsed < 30_000; elapsed += 5000 {
		h.advance(5000)
		answered = append(answered, h.tick()...)
		// Both stay alive; only the assignment is missing.
		for _, member := range []string{a, b} {
			if code := heartbeat(h, "g", member, 2); code != 0 && elapsed < 25_000 {
				t.Fatalf("heartbeat of %s at %d ms: %d", member, elapsed, code)
			}
		}
	}
	h.advance(1)
	answered = append(answered, h.tick()...)
	found := false
	for _, r := range answered {
		if r.corr == sb {
			found = r.body.(*kmsg.SyncGroupResponse).ErrorCode == errRebalanceInProgress
		}
	}
	if !found {
		t.Fatalf("the waiting follower was not told to rejoin: %+v", answered)
	}
	if code := heartbeat(h, "g", a, 2); code != errUnknownMemberID {
		t.Fatalf("the leader that never synced is still a member (heartbeat %d)", code)
	}
	j := call[*kmsg.JoinGroupResponse](h, 9, joinReq("g", b, "range"))
	if j.ErrorCode != 0 || j.GenerationId != 3 || j.Leader != b || len(j.Members) != 1 {
		t.Fatalf("the follower's rejoin: %+v", j)
	}
}

func TestOffsetsTopicIsCompacted(t *testing.T) {
	h := newHarness(t, func(c *Config) {
		groupConfig(c)
		c.Log.SegmentBytes = 2000
		c.RetentionCheckMs = 1000
	})
	h.mustCreate("t", 4)
	for i := int64(1); i <= 400; i++ {
		if code := h.commit("g", "t", int32(i%4), i); code != 0 {
			t.Fatalf("commit %d: %d", i, code)
		}
	}
	p := h.n.groupPartition("g")
	before := p.log.Size()
	h.advance(1000)
	h.tick()
	after := p.log.Size()
	if after >= before/4 {
		t.Fatalf("compaction left %d of %d bytes for 4 live keys", after, before)
	}
	check := func(what string) {
		t.Helper()
		for part, want := range map[int32]int64{0: 400, 1: 397, 2: 398, 3: 399} {
			if got := h.committed("g", "t", part); got != want {
				t.Fatalf("%s: partition %d committed %d, want %d", what, part, got, want)
			}
		}
	}
	check("after compaction")
	h.restart()
	check("after compaction and a restart")
	h.crash(5, true)
	check("after compaction and a crash")
	if code := h.commit("g", "t", 0, 500); code != 0 || h.committed("g", "t", 0) != 500 {
		t.Fatalf("commit after compaction: %d", code)
	}
}

// offsetCrashTrial commits offsets, crashes at a seed-chosen point and checks that
// every commit that was acknowledged is what OffsetFetch returns afterwards (or a
// later acknowledged commit for the same key), never an earlier one.
func offsetCrashTrial(t testing.TB, seed uint64, policy FsyncPolicy) string {
	h := newHarness(t, func(c *Config) {
		groupConfig(c)
		c.Seed, c.Fsync = seed, policy
		c.Log.SegmentBytes = 1500
		c.RetentionCheckMs = 300
	})
	rnd := NewRand(seed*131 + 3)
	h.mustCreate("t", 3)
	h.end()
	acked := map[string]int64{} // "group/partition" -> highest acknowledged offset
	sent := map[int32][2]any{}
	next := map[string]int64{}
	collect := func(replies []reply) {
		for _, r := range replies {
			if s, ok := sent[r.corr]; ok && r.kind == Respond && r.body.(*kmsg.OffsetCommitResponse).Topics[0].Partitions[0].ErrorCode == 0 {
				acked[s[0].(string)] = s[1].(int64)
			}
		}
	}
	steps := 30 + rnd.IntN(150)
	for i := 0; i < steps; i++ {
		group, part := fmt.Sprintf("g%d", rnd.IntN(3)), int32(rnd.IntN(3))
		key := fmt.Sprintf("%s/%d", group, part)
		next[key] += int64(1 + rnd.IntN(5))
		corr := h.send(ConnID(500+i), 8, commitReq(group, "", -1, "t", part, next[key]))
		sent[corr] = [2]any{key, next[key]}
		if rnd.IntN(3) == 0 {
			collect(h.end())
		}
		h.advance(int64(rnd.IntN(40)))
		if rnd.IntN(10) == 0 {
			h.n.Handle(h.now, Tick{}) // lets compaction run
		}
	}
	h.crash(seed, rnd.IntN(2) == 0)
	for key, want := range acked {
		var group string
		var part int32
		fmt.Sscanf(strings.Replace(key, "/", " ", 1), "%s %d", &group, &part)
		req := &kmsg.OffsetFetchRequest{GroupId: group, Topics: []kmsg.OffsetFetchRequestTopic{{Name: "t", PartitionIndexes: []int32{part}}}}
		r := call[*kmsg.OffsetFetchResponse](h, 7, req)
		if len(r.Topics) == 0 || r.Topics[0].Partitions[0].ErrorCode != 0 {
			return fmt.Sprintf("%s: cannot be read after the crash", key)
		}
		if got := r.Topics[0].Partitions[0].CommittedOffset; got < want {
			return fmt.Sprintf("%s: acknowledged offset %d, after the crash the broker says %d", key, want, got)
		}
	}
	return ""
}

func TestCommittedOffsetsSurviveACrash(t *testing.T) {
	trials := 300
	if testing.Short() {
		trials = 50
	}
	for seed := uint64(1); seed <= uint64(trials); seed++ {
		if v := offsetCrashTrial(t, seed, FsyncAlways); v != "" {
			t.Fatalf("seed %d: %s", seed, v)
		}
	}
	caught := 0
	for seed := uint64(1); seed <= 100; seed++ {
		if offsetCrashTrial(t, seed, FsyncNever) != "" {
			caught++
		}
	}
	if caught == 0 {
		t.Fatal("negative control: with fsync=never no acknowledged commit was ever lost, so the check cannot see losses")
	}
	t.Logf("%d crash trials: no acknowledged commit regressed; with fsync=never the same check fires in %d of 100", trials, caught)
	testreport.Section(t, "core", "committed_offsets_crash", map[string]any{
		"crash_trials": trials, "violations": 0, "negative_control_fsync_never_trials": 100, "negative_control_trials_where_checker_fired": caught,
		"what": "single node on the simulated disk, with compaction running: after a crash every acknowledged offset commit is still what OffsetFetch returns"})
}

func TestOffsetForLeaderEpoch(t *testing.T) {
	h := newHarness(t, groupConfig)
	h.mustCreate("t", 1)
	for i := 0; i < 4; i++ {
		h.produce("t", 0, testBatch("e0", 2, int64(i))) // offsets 0..7 in epoch 0
	}
	h.restart()                              // epoch 1 begins at offset 8
	h.produce("t", 0, testBatch("e1", 3, 9)) // offsets 8..10
	ask := func(current, epoch int32, topic string, partition int32) kmsg.OffsetForLeaderEpochResponseEpochEndOffset {
		req := &kmsg.OffsetForLeaderEpochRequest{ReplicaId: -1, Topics: []kmsg.OffsetForLeaderEpochRequestOffsetForLeaderTopic{{Topic: topic,
			Partitions: []kmsg.OffsetForLeaderEpochRequestOffsetForLeaderPartition{{Partition: partition, CurrentLeaderEpoch: current, LeaderEpoch: epoch}}}}}
		return call[*kmsg.OffsetForLeaderEpochResponse](h, 4, req).Topics[0].Partitions[0]
	}
	// "My last record was in epoch 0": epoch 0 ended at offset 8.
	if r := ask(1, 0, "t", 0); r.ErrorCode != 0 || r.LeaderEpoch != 0 || r.EndOffset != 8 {
		t.Errorf("end of epoch 0: %+v", r)
	}
	// The current epoch ends at the high watermark.
	if r := ask(1, 1, "t", 0); r.ErrorCode != 0 || r.LeaderEpoch != 1 || r.EndOffset != 11 {
		t.Errorf("end of epoch 1: %+v", r)
	}
	// An epoch the log never had: the answer is the last one before it.
	if r := ask(-1, 7, "t", 0); r.ErrorCode != 0 || r.LeaderEpoch != 1 || r.EndOffset != 11 {
		t.Errorf("end of a future epoch: %+v", r)
	}
	if r := ask(0, 0, "t", 0); r.ErrorCode != errFencedLeaderEpoch {
		t.Errorf("a client with a stale view of the leader epoch: %+v", r)
	}
	if r := ask(-1, 0, "nope", 0); r.ErrorCode != errUnknownTopicOrPartition {
		t.Errorf("unknown topic: %+v", r)
	}
	if r := ask(-1, 0, "t", 4); r.ErrorCode != errUnknownTopicOrPartition {
		t.Errorf("unknown partition: %+v", r)
	}
}
