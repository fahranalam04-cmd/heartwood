package core

import (
	"bytes"
	"encoding/binary"
	"os"
	"strings"
	"testing"

	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/internal/testreport"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

func TestApiVersionsIsTheHandlerTable(t *testing.T) {
	h := newHarness(t)
	for _, version := range []int16{0, 2, 3, 5} {
		req := &kmsg.ApiVersionsRequest{}
		req.SetDefaults()
		req.ClientSoftwareName, req.ClientSoftwareVersion = "test", "1"
		resp := call[*kmsg.ApiVersionsResponse](h, version, req)
		served := ServedAPIs()
		if resp.ErrorCode != 0 || len(resp.ApiKeys) != len(served) {
			t.Fatalf("v%d: error %d, %d keys, want %d", version, resp.ErrorCode, len(resp.ApiKeys), len(served))
		}
		for i, a := range served {
			got := resp.ApiKeys[i]
			if got.ApiKey != a.Key || got.MinVersion != a.Min || got.MaxVersion != a.Max {
				t.Errorf("v%d: advertised %+v, table says %+v", version, got, a)
			}
		}
	}
}

// TestServedRangesAreRealAndDocumented ties the three statements of "what the
// broker serves" together: the handler table, Kafka's definitions, and the
// committed protocol/SUPPORTED.md.
func TestServedRangesAreRealAndDocumented(t *testing.T) {
	prev := int16(-1)
	for _, a := range ServedAPIs() {
		def, ok := kmsg.LookupAPI(a.Key)
		if !ok || a.Min < def.MinVersion || a.Max > def.MaxVersion || a.Min > a.Max {
			t.Errorf("%s: serves %d-%d but Kafka 4.4.0 defines %d-%d", a.Name, a.Min, a.Max, def.MinVersion, def.MaxVersion)
		}
		if def.Unstable && a.Max == def.MaxVersion {
			t.Errorf("%s: serves a version Kafka marks unstable", a.Name)
		}
		if a.Key <= prev {
			t.Errorf("table not in key order at %s", a.Name)
		}
		prev = a.Key
		for v := def.MinVersion; v <= def.MaxVersion; v++ {
			if Serves(a.Key, v) != (v >= a.Min && v <= a.Max) {
				t.Errorf("Serves(%s, %d) disagrees with the table", a.Name, v)
			}
		}
	}
	doc, err := os.ReadFile("../../protocol/SUPPORTED.md")
	if err != nil {
		t.Fatal(err)
	}
	testreport.Section(t, "protocol", "served_apis", ServedAPIs())
	if strings.ReplaceAll(string(doc), "\r\n", "\n") != SupportedMarkdown() {
		t.Error("protocol/SUPPORTED.md is stale: regenerate it with `heartwood api-versions --markdown`")
	}
}

func TestUnsupportedVersions(t *testing.T) {
	// A future ApiVersions version gets an answer the client can read: version 0,
	// error UNSUPPORTED_VERSION, and the supported ranges.
	fake := make([]byte, 12)
	binary.BigEndian.PutUint16(fake[0:], uint16(kmsg.KeyApiVersions))
	binary.BigEndian.PutUint16(fake[2:], 99)
	binary.BigEndian.PutUint32(fake[4:], 77)
	req, err := ParseRequest(1, fake)
	if err != nil || !req.Unsupported || req.Version != 0 || req.CorrelationID != 77 {
		t.Fatalf("ApiVersions v99: %+v %v", req, err)
	}
	h := newHarness(t)
	h.sent[77] = sentReq{kmsg.KeyApiVersions, 0}
	h.n.Handle(h.now, req)
	out := h.end()
	if len(out) != 1 || out[0].body.(*kmsg.ApiVersionsResponse).ErrorCode != errUnsupportedVersion ||
		len(out[0].body.(*kmsg.ApiVersionsResponse).ApiKeys) == 0 {
		t.Fatalf("answer to ApiVersions v99: %+v", out)
	}
	// Any other unserved key or version is refused outright.
	for _, c := range []struct{ key, version int16 }{{kmsg.KeyProduce, 2}, {kmsg.KeyFetch, 19}, {kmsg.KeyJoinGroup, 4}, {kmsg.KeyEndTxn, 3}, {999, 0}} {
		binary.BigEndian.PutUint16(fake[0:], uint16(c.key))
		binary.BigEndian.PutUint16(fake[2:], uint16(c.version))
		if _, err := ParseRequest(1, fake); err == nil {
			t.Errorf("key %d v%d was accepted", c.key, c.version)
		}
	}
	// Garbage after a valid request is an error, not ignored.
	good := frame(kmsg.KeyMetadata, 9, 1, &kmsg.MetadataRequest{})
	if _, err := ParseRequest(1, append(good, 0)); err == nil {
		t.Error("trailing byte accepted")
	}
	if _, err := ParseRequest(1, good[:len(good)-1]); err == nil {
		t.Error("truncated request accepted")
	}
}

func TestTopicLifecycle(t *testing.T) {
	h := newHarness(t)
	id := h.mustCreate("orders", 3)
	if id == ([16]byte{}) {
		t.Fatal("no topic id")
	}
	cases := []struct {
		name       string
		partitions int32
		rf         int16
		config     string
		want       int16
	}{
		{"orders", 1, 1, "", errTopicAlreadyExists},
		{"bad name!", 1, 1, "", errInvalidTopic},
		{"", 1, 1, "", errInvalidTopic},
		{"p0", 0, 1, "", errInvalidPartitions},
		{"rf2", 1, 2, "", errInvalidReplicationFactor},
		{"cfg", 1, 1, "no.such.config", errInvalidConfig},
		{"compact", 1, 1, "cleanup.policy=compact", errInvalidConfig},
		{"defaults", -1, -1, "", errNone},
	}
	for _, c := range cases {
		req := &kmsg.CreateTopicsRequest{TimeoutMs: 1000, Topics: []kmsg.CreateTopicsRequestCreatableTopic{{Name: c.name, NumPartitions: c.partitions, ReplicationFactor: c.rf}}}
		if c.config != "" {
			k, v, _ := strings.Cut(c.config, "=")
			req.Topics[0].Configs = []kmsg.CreateTopicsRequestCreatableTopicConfig{{Name: k, Value: kmsg.Str(v)}}
		}
		if got := call[*kmsg.CreateTopicsResponse](h, 5, req).Topics[0]; got.ErrorCode != c.want {
			t.Errorf("create %q: error %d (%v), want %d", c.name, got.ErrorCode, got.ErrorMessage, c.want)
		}
	}
	// validate_only checks but does not create.
	vo := &kmsg.CreateTopicsRequest{ValidateOnly: true, Topics: []kmsg.CreateTopicsRequestCreatableTopic{{Name: "dry", NumPartitions: 2, ReplicationFactor: 1}}}
	if got := call[*kmsg.CreateTopicsResponse](h, 7, vo).Topics[0]; got.ErrorCode != 0 || got.NumPartitions != 2 {
		t.Errorf("validate only: %+v", got)
	}

	md := call[*kmsg.MetadataResponse](h, 12, &kmsg.MetadataRequest{}) // null topic list: all topics
	if len(md.Topics) != 2 || *md.Topics[0].Name != "orders" || *md.Topics[1].Name != "defaults" || len(md.Brokers) != 1 {
		t.Fatalf("metadata for all topics: %+v", md.Topics)
	}
	if len(md.Topics[0].Partitions) != 3 || md.Topics[0].TopicId != id || len(md.Topics[1].Partitions) != 1 {
		t.Fatalf("metadata partitions: %+v", md.Topics)
	}
	for i, p := range md.Topics[0].Partitions {
		if p.PartitionIndex != int32(i) || p.LeaderId != 1 || p.LeaderEpoch != 0 || len(p.IsrNodes) != 1 {
			t.Errorf("partition metadata: %+v", p)
		}
	}
	byName := &kmsg.MetadataRequest{Topics: []kmsg.MetadataRequestTopic{{Name: kmsg.Str("orders")}, {Name: kmsg.Str("dry")}, {TopicId: id}}}
	md = call[*kmsg.MetadataResponse](h, 12, byName)
	if md.Topics[0].ErrorCode != 0 || md.Topics[1].ErrorCode != errUnknownTopicOrPartition || md.Topics[2].ErrorCode != 0 || *md.Topics[2].Name != "orders" {
		t.Fatalf("metadata by name and id: %+v", md.Topics)
	}
	if md = call[*kmsg.MetadataResponse](h, 6, &kmsg.MetadataRequest{Topics: []kmsg.MetadataRequestTopic{}}); len(md.Topics) != 0 {
		t.Fatalf("an empty topic list must return no topics, got %d", len(md.Topics))
	}

	// Delete by name (v5) and by id (v6); unknown ones are errors.
	del := call[*kmsg.DeleteTopicsResponse](h, 5, &kmsg.DeleteTopicsRequest{TopicNames: []string{"defaults", "nope"}, TimeoutMs: 1000})
	if del.Responses[0].ErrorCode != 0 || del.Responses[1].ErrorCode != errUnknownTopicOrPartition {
		t.Fatalf("delete by name: %+v", del.Responses)
	}
	h.produce("orders", 0, testBatch("a", 3, 1))
	del = call[*kmsg.DeleteTopicsResponse](h, 6, &kmsg.DeleteTopicsRequest{TimeoutMs: 1000, Topics: []kmsg.DeleteTopicsRequestDeleteTopicState{{TopicId: id}, {TopicId: [16]byte{9}}}})
	if del.Responses[0].ErrorCode != 0 || *del.Responses[0].Name != "orders" || del.Responses[1].ErrorCode != errUnknownTopicID {
		t.Fatalf("delete by id: %+v", del.Responses)
	}
	if pr := h.produce("orders", 0, testBatch("b", 1, 1)); pr.ErrorCode != errUnknownTopicOrPartition {
		t.Fatalf("produce to a deleted topic: %d", pr.ErrorCode)
	}
	for _, p := range h.fs.Paths() {
		if strings.HasPrefix(p, "topics/") {
			t.Errorf("file left behind after topic deletion: %s", p)
		}
	}
	// Same name again is a new topic: new id, empty log.
	id2 := h.mustCreate("orders", 1)
	if id2 == id {
		t.Fatal("recreated topic reused the old id")
	}
	if pr := h.produce("orders", 0, testBatch("c", 1, 1)); pr.ErrorCode != 0 || pr.BaseOffset != 0 {
		t.Fatalf("produce to the recreated topic: %+v", pr)
	}
}

func TestTwoCreatesOfOneNameInOneBatch(t *testing.T) {
	h := newHarness(t)
	mk := func() *kmsg.CreateTopicsRequest {
		return &kmsg.CreateTopicsRequest{TimeoutMs: 1000, Topics: []kmsg.CreateTopicsRequestCreatableTopic{{Name: "race", NumPartitions: 1, ReplicationFactor: 1}}}
	}
	// Both arrive before either is committed, so both pass the first check; the
	// metadata log decides, and exactly one wins.
	a, b := h.send(1, 7, mk()), h.send(2, 7, mk())
	if out := h.take(); len(out) != 0 {
		t.Fatalf("a topic creation was answered before it was committed: %+v", out)
	}
	codes := map[int32]int16{}
	for _, r := range h.end() {
		codes[r.corr] = r.body.(*kmsg.CreateTopicsResponse).Topics[0].ErrorCode
	}
	if codes[a] != 0 || codes[b] != errTopicAlreadyExists {
		t.Fatalf("outcomes: first %d, second %d", codes[a], codes[b])
	}
}

func TestProduceIsAcknowledgedOnlyAfterCommit(t *testing.T) {
	h := newHarness(t)
	h.mustCreate("t", 1)
	b1, b2 := testBatch("x", 3, 100), testBatch("y", 2, 200)
	c1 := h.send(1, 9, produceReq("t", 0, -1, b1))
	c2 := h.send(2, 9, produceReq("t", 0, 1, b2))
	c3 := h.send(3, 9, produceReq("t", 0, 0, testBatch("z", 1, 300)))
	// Nothing appended in this batch of events is durable yet. A fetch sees none
	// of it, and neither acks=all nor acks=1 has been answered. acks=0 never is.
	h.send(4, 12, fetchReq("t", 0, 0, 0, 0))
	early := h.take()
	if len(early) != 2 {
		t.Fatalf("expected the fetch reply and the acks=0 release before commit, got %+v", early)
	}
	for _, r := range early {
		switch {
		case r.corr == c3 && r.kind == Release:
		case r.kind == Respond:
			p := r.body.(*kmsg.FetchResponse).Responses[0].Partitions[0]
			if len(p.Records) != 0 || p.HighWatermark != 0 {
				t.Fatalf("fetch saw uncommitted data: hw %d, %d bytes", p.HighWatermark, len(p.Records))
			}
		default:
			t.Fatalf("unexpected early output %+v", r)
		}
	}
	syncs := h.fs.Syncs
	acked := map[int32]int64{}
	for _, r := range h.end() {
		acked[r.corr] = r.body.(*kmsg.ProduceResponse).Responses[0].PartitionResponses[0].BaseOffset
	}
	if len(acked) != 2 || acked[c1] != 0 || acked[c2] != 3 {
		t.Fatalf("acknowledgements after commit: %v", acked)
	}
	if h.fs.Syncs-syncs != 1 {
		t.Fatalf("three produce requests took %d syncs; group commit should need 1", h.fs.Syncs-syncs)
	}
	got := h.readAll("t", 0, 0)
	if len(got) != 3 || !bytes.Equal(got[0][record.HeaderSize:], b1[record.HeaderSize:]) {
		t.Fatalf("read back %d batches", len(got))
	}
	for i, b := range got {
		hd, err := record.Validate(b)
		if err != nil || hd.LeaderEpoch != 0 || hd.BaseOffset != []int64{0, 3, 5}[i] {
			t.Fatalf("stored batch %d: %+v %v", i, hd, err)
		}
	}
}

func TestProduceRejections(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.MaxMessageBytes = 2000 })
	id := h.mustCreate("t", 2)
	good := testBatch("g", 2, 1)
	corrupt := append([]byte(nil), good...)
	corrupt[len(corrupt)-1] ^= 1
	oldMagic := append([]byte(nil), good...)
	oldMagic[16] = 1
	txn := append([]byte(nil), good...)
	record.SetProducer(txn, 7, 0, 0)
	binary.BigEndian.PutUint16(txn[record.OffsetAttributes:], 0x10)
	record.Seal(txn)
	noSeq := append([]byte(nil), good...)
	record.SetProducer(noSeq, 7, 0, -1)
	control := record.Build(1, true, []record.SimpleRecord{{Key: []byte{0, 0, 0, 0}}})
	big := record.Build(1, false, []record.SimpleRecord{{Value: make([]byte, 3000)}})
	cases := []struct {
		name  string
		batch []byte
		want  int16
	}{
		{"corrupt", corrupt, errCorruptMessage},
		{"truncated", good[:len(good)-3], errCorruptMessage},
		{"two batches", append(append([]byte(nil), good...), good...), errInvalidRecord},
		{"magic 1", oldMagic, errUnsupportedForMessageFmt},
		{"transactional", txn, errInvalidTxnState},
		{"producer id without a sequence", noSeq, errInvalidRecord},
		{"control", control, errInvalidRecord},
		{"too large", big, errMessageTooLarge},
	}
	for _, c := range cases {
		if pr := h.produce("t", 0, c.batch); pr.ErrorCode != c.want || pr.BaseOffset != -1 {
			t.Errorf("%s: error %d base %d, want error %d", c.name, pr.ErrorCode, pr.BaseOffset, c.want)
		}
	}
	if pr := h.produce("t", 5, good); pr.ErrorCode != errUnknownTopicOrPartition {
		t.Errorf("partition out of range: %d", pr.ErrorCode)
	}
	if pr := h.produce("nope", 0, good); pr.ErrorCode != errUnknownTopicOrPartition {
		t.Errorf("unknown topic: %d", pr.ErrorCode)
	}
	bad := produceReq("t", 0, 2, good)
	if pr := call[*kmsg.ProduceResponse](h, 9, bad).Responses[0].PartitionResponses[0]; pr.ErrorCode != errInvalidRequiredAcks {
		t.Errorf("acks=2: %d", pr.ErrorCode)
	}
	// Version 13 names topics by id.
	byID := &kmsg.ProduceRequest{Acks: -1, TimeoutMs: 1000, TopicData: []kmsg.ProduceRequestTopicProduceData{
		{TopicId: id, PartitionData: []kmsg.ProduceRequestPartitionProduceData{{Index: 1, Records: testBatch("id", 1, 1)}}},
		{TopicId: [16]byte{1}, PartitionData: []kmsg.ProduceRequestPartitionProduceData{{Index: 0, Records: testBatch("id", 1, 1)}}}}}
	resp := call[*kmsg.ProduceResponse](h, 13, byID)
	if resp.Responses[0].PartitionResponses[0].ErrorCode != 0 || resp.Responses[0].TopicId != id ||
		resp.Responses[1].PartitionResponses[0].ErrorCode != errUnknownTopicID {
		t.Errorf("produce by topic id: %+v", resp.Responses)
	}
	// None of the rejected batches reached the log.
	if n := len(h.readAll("t", 0, 0)); n != 0 {
		t.Errorf("partition 0 holds %d batches after only rejected produces", n)
	}
	// acks=0 with an error: the connection is closed, since no response can say so.
	h.send(9, 9, produceReq("t", 0, 0, corrupt))
	if out := h.take(); len(out) != 1 || out[0].kind != Close || out[0].conn != 9 {
		t.Errorf("acks=0 with a corrupt batch: %+v", out)
	}
	h.end()
}

func TestLongPollFetch(t *testing.T) {
	h := newHarness(t)
	h.mustCreate("t", 2)
	// Parked: nothing to read, willing to wait.
	c1 := h.send(1, 12, fetchReq("t", 0, 0, 500, 1))
	if out := h.end(); len(out) != 0 {
		t.Fatalf("fetch on an empty partition answered immediately: %+v", out)
	}
	if at, ok := h.n.NextDeadline(); !ok || at != h.now.Mono+500*Millisecond {
		t.Fatalf("next deadline %d %v, want the fetch's max wait", at-h.now.Mono, ok)
	}
	// A produce to another partition does not wake it.
	h.advance(100)
	h.send(2, 9, produceReq("t", 1, -1, testBatch("other", 1, 1)))
	if out := h.end(); len(out) != 1 || out[0].conn != 2 {
		t.Fatalf("produce to another partition: %+v", out)
	}
	// A produce to its partition completes it, in the same batch that commits the data.
	h.advance(100)
	b := testBatch("data", 2, 5)
	h.send(2, 9, produceReq("t", 0, -1, b))
	out := h.end()
	var fetched *kmsg.FetchResponsePartitionData
	for _, r := range out {
		if r.corr == c1 {
			fetched = &r.body.(*kmsg.FetchResponse).Responses[0].Partitions[0]
		}
	}
	if len(out) != 2 || fetched == nil || !bytes.Equal(fetched.Records[record.HeaderSize:], b[record.HeaderSize:]) || fetched.HighWatermark != 2 {
		t.Fatalf("long poll was not completed by the produce: %+v", out)
	}
	// Deadline: answered empty, at the deadline and not before.
	c2 := h.send(1, 12, fetchReq("t", 0, 2, 300, 1))
	h.end()
	h.advance(299)
	if out := h.tick(); len(out) != 0 {
		t.Fatalf("fetch answered before its deadline: %+v", out)
	}
	h.advance(1)
	out = h.tick()
	if len(out) != 1 || out[0].corr != c2 || len(out[0].body.(*kmsg.FetchResponse).Responses[0].Partitions[0].Records) != 0 {
		t.Fatalf("fetch at its deadline: %+v", out)
	}
	// min_bytes larger than what arrives: keeps waiting, then returns what there is.
	c3 := h.send(1, 12, fetchReq("t", 0, 2, 400, 100_000))
	h.end()
	h.send(2, 9, produceReq("t", 0, -1, testBatch("small", 1, 9)))
	if out := h.end(); len(out) != 1 || out[0].conn != 2 {
		t.Fatalf("fetch with a large min_bytes answered early: %+v", out)
	}
	h.advance(400)
	out = h.tick()
	if len(out) != 1 || out[0].corr != c3 || len(out[0].body.(*kmsg.FetchResponse).Responses[0].Partitions[0].Records) == 0 {
		t.Fatalf("fetch with a large min_bytes at its deadline: %+v", out)
	}
	// A closed connection leaves nothing parked behind.
	h.send(7, 12, fetchReq("t", 0, 3, 60_000, 1))
	h.end()
	h.n.Handle(h.now, ConnClosed{Conn: 7})
	h.send(2, 9, produceReq("t", 0, -1, testBatch("late", 1, 9)))
	if out := h.end(); len(out) != 1 || out[0].conn != 2 {
		t.Fatalf("a closed connection's fetch was answered: %+v", out)
	}
	for _, p := range h.n.allPartitions() {
		if len(p.fetchWaits) != 0 || len(p.produceWaits) != 0 {
			t.Fatalf("partition still holds %d fetch and %d produce waiters", len(p.fetchWaits), len(p.produceWaits))
		}
	}
	if len(h.n.conns) != 0 {
		t.Fatalf("%d connections still have a parked request", len(h.n.conns))
	}
	if _, ok := h.n.NextDeadline(); !ok {
		t.Fatal("the retention timer should always be scheduled")
	}
}

func TestFetchErrorsAndEpochs(t *testing.T) {
	h := newHarness(t)
	id := h.mustCreate("t", 1)
	for i := 0; i < 5; i++ {
		h.produce("t", 0, testBatch("a", 2, int64(i)))
	}
	if pr := h.fetch("t", 0, 11); pr.ErrorCode != errOffsetOutOfRange || pr.HighWatermark != 10 || pr.LogStartOffset != 0 {
		t.Errorf("fetch past the end: %+v", pr)
	}
	if pr := h.fetch("t", 0, 10); pr.ErrorCode != 0 || len(pr.Records) != 0 {
		t.Errorf("fetch at the end: %+v", pr)
	}
	if pr := h.fetch("t", 3, 0); pr.ErrorCode != errUnknownTopicOrPartition {
		t.Errorf("unknown partition: %d", pr.ErrorCode)
	}
	withEpoch := func(current, lastFetched int32, offset int64) *kmsg.FetchResponsePartitionData {
		req := fetchReq("", 0, offset, 0, 0)
		req.Topics[0].TopicId = id
		req.Topics[0].Partitions[0].CurrentLeaderEpoch = current
		req.Topics[0].Partitions[0].LastFetchedEpoch = lastFetched
		return &call[*kmsg.FetchResponse](h, 16, req).Responses[0].Partitions[0]
	}
	if pr := withEpoch(0, -1, 0); pr.ErrorCode != 0 || len(pr.Records) == 0 {
		t.Errorf("current epoch: %+v", pr.ErrorCode)
	}
	if pr := withEpoch(5, -1, 0); pr.ErrorCode != errUnknownLeaderEpoch {
		t.Errorf("epoch from the future: %d", pr.ErrorCode)
	}
	h.restart() // a new leader epoch begins at offset 10
	h.produce("t", 0, testBatch("b", 2, 9))
	if pr := withEpoch(0, -1, 0); pr.ErrorCode != errFencedLeaderEpoch {
		t.Errorf("stale epoch: %d", pr.ErrorCode)
	}
	if pr := withEpoch(1, 1, 10); pr.ErrorCode != 0 || len(pr.Records) == 0 || pr.DivergingEpoch.EndOffset != -1 {
		t.Errorf("consistent position: %+v", pr)
	}
	// The client claims to have read offset 11 in epoch 0, but epoch 0 ended at 10:
	// its log has diverged, and the broker says where.
	if pr := withEpoch(1, 0, 12); pr.ErrorCode != 0 || len(pr.Records) != 0 || pr.DivergingEpoch.Epoch != 0 || pr.DivergingEpoch.EndOffset != 10 {
		t.Errorf("diverged position: %+v", pr)
	}
	// By unknown topic id.
	req := fetchReq("", 0, 0, 0, 0)
	req.Topics[0].TopicId = [16]byte{7}
	if pr := call[*kmsg.FetchResponse](h, 13, req).Responses[0].Partitions[0]; pr.ErrorCode != errUnknownTopicID {
		t.Errorf("unknown topic id: %d", pr.ErrorCode)
	}
	// Sessions and follower fetches are refused.
	req = fetchReq("t", 0, 0, 0, 0)
	req.SessionId = 5
	if resp := call[*kmsg.FetchResponse](h, 12, req); resp.ErrorCode != errFetchSessionIDNotFound {
		t.Errorf("fetch naming a session: %d", resp.ErrorCode)
	}
	req = fetchReq("t", 0, 0, 0, 0)
	req.ReplicaId = 2
	if resp := call[*kmsg.FetchResponse](h, 12, req); resp.ErrorCode != errInvalidRequest {
		t.Errorf("follower fetch: %d", resp.ErrorCode)
	}
}

func TestFetchSizeLimits(t *testing.T) {
	h := newHarness(t)
	h.mustCreate("t", 2)
	for p := int32(0); p < 2; p++ {
		for i := 0; i < 4; i++ {
			h.produce("t", p, testBatch("s", 4, int64(i)))
		}
	}
	one := len(testBatch("s", 4, 0))
	req := fetchReq("t", 0, 0, 0, 0)
	second := req.Topics[0].Partitions[0]
	second.Partition = 1
	req.Topics[0].Partitions = append(req.Topics[0].Partitions, second)
	sizes := func(maxBytes, partMax int32) (int, int) {
		req.MaxBytes = maxBytes
		req.Topics[0].Partitions[0].PartitionMaxBytes, req.Topics[0].Partitions[1].PartitionMaxBytes = partMax, partMax
		parts := call[*kmsg.FetchResponse](h, 12, req).Responses[0].Partitions
		return len(parts[0].Records), len(parts[1].Records)
	}
	if a, b := sizes(1<<20, 1<<20); a != 4*one || b != 4*one {
		t.Errorf("no limits: %d %d", a, b)
	}
	// A limit smaller than one batch still returns one batch, for the first
	// partition only, so a consumer can always progress.
	if a, b := sizes(10, 1<<20); a != one || b != 0 {
		t.Errorf("tiny response limit: %d %d, want %d 0", a, b, one)
	}
	if a, b := sizes(1<<20, int32(2*one+5)); a != 2*one || b != 2*one {
		t.Errorf("partition limit of two batches: %d %d", a, b)
	}
	if a, b := sizes(int32(3*one), 1<<20); a != 3*one || b != 0 {
		t.Errorf("response limit of three batches: %d %d", a, b)
	}
}

func TestListOffsets(t *testing.T) {
	h := newHarness(t)
	h.mustCreate("t", 1)
	// 6 batches of 5 records; record i has timestamp 1000 + 10*i.
	for b := 0; b < 6; b++ {
		recs := make([]record.SimpleRecord, 5)
		for i := range recs {
			recs[i] = record.SimpleRecord{Value: []byte("v"), TimestampDelta: int64(10 * i)}
		}
		h.produce("t", 0, record.Build(int64(1000+50*b), false, recs))
	}
	ask := func(version int16, ts int64) kmsg.ListOffsetsResponseListOffsetsPartitionResponse {
		req := &kmsg.ListOffsetsRequest{ReplicaId: -1, Topics: []kmsg.ListOffsetsRequestListOffsetsTopic{{Name: "t",
			Partitions: []kmsg.ListOffsetsRequestListOffsetsPartition{{PartitionIndex: 0, CurrentLeaderEpoch: -1, Timestamp: ts}}}}}
		return call[*kmsg.ListOffsetsResponse](h, version, req).Topics[0].Partitions[0]
	}
	type want struct{ offset, ts int64 }
	for ts, w := range map[int64]want{
		-1: {30, -1}, -2: {0, -1}, -3: {29, 1290}, -4: {0, -1},
		1000: {0, 1000}, 1001: {1, 1010}, 1170: {17, 1170}, 1175: {18, 1180}, 1290: {29, 1290}, 1291: {-1, -1}, 0: {0, 1000},
	} {
		if got := ask(8, ts); got.ErrorCode != 0 || got.Offset != w.offset || got.Timestamp != w.ts {
			t.Errorf("timestamp %d: offset %d ts %d err %d, want %+v", ts, got.Offset, got.Timestamp, got.ErrorCode, w)
		}
	}
	if got := ask(3, 1175); got.Offset != 18 {
		t.Errorf("v3 lookup: %+v", got)
	}
	if got := ask(6, -3); got.ErrorCode != errInvalidRequest {
		t.Errorf("max-timestamp lookup before v7: %+v", got)
	}
	if got := ask(8, -5); got.ErrorCode != errInvalidRequest {
		t.Errorf("tiered-storage lookup: %+v", got)
	}
	if got := ask(8, 1170); got.LeaderEpoch != 0 {
		t.Errorf("leader epoch of the answer: %d", got.LeaderEpoch)
	}
}

func TestRestartKeepsEverything(t *testing.T) {
	h := newHarness(t)
	id := h.mustCreate("keep", 2)
	h.mustCreate("gone", 1)
	var want [][]byte
	for i := 0; i < 30; i++ {
		b := testBatch("r", 3, int64(i))
		h.produce("keep", 0, b)
		want = append(want, b)
	}
	call[*kmsg.DeleteTopicsResponse](h, 5, &kmsg.DeleteTopicsRequest{TopicNames: []string{"gone"}, TimeoutMs: 1000})
	cluster := h.n.ClusterID()
	check := func(epoch int32) {
		t.Helper()
		if h.n.ClusterID() != cluster {
			t.Fatal("cluster id changed")
		}
		md := call[*kmsg.MetadataResponse](h, 12, &kmsg.MetadataRequest{})
		if len(md.Topics) != 1 || md.Topics[0].TopicId != id || md.Topics[0].Partitions[0].LeaderEpoch != epoch {
			t.Fatalf("metadata after restart: %+v", md.Topics)
		}
		got := h.readAll("keep", 0, 0)
		if len(got) != len(want) {
			t.Fatalf("%d batches after restart, want %d", len(got), len(want))
		}
		for i := range got {
			if !bytes.Equal(got[i][record.HeaderSize:], want[i][record.HeaderSize:]) {
				t.Fatalf("batch %d changed across restart", i)
			}
		}
	}
	check(0)
	h.restart()
	check(1)
	h.crash(7, true)
	check(2)
	// New writes carry the new epoch and continue the offsets.
	if pr := h.produce("keep", 0, testBatch("new", 1, 99)); pr.BaseOffset != 90 {
		t.Fatalf("offset after restarts: %d", pr.BaseOffset)
	}
	got := h.readAll("keep", 0, 90)
	if hd, _ := record.ParseHeader(got[0]); hd.LeaderEpoch != 2 {
		t.Fatalf("epoch stamped on a batch after two restarts: %d", hd.LeaderEpoch)
	}
}

func TestOrphanedPartitionDirectoriesAreRemoved(t *testing.T) {
	h := newHarness(t)
	h.mustCreate("t", 1)
	h.n.Shutdown()
	h.fs.MkdirAll("topics/00000000000000000000000000000000-0")
	f, _ := h.fs.Open("topics/00000000000000000000000000000000-0/00000000000000000000.log", true)
	f.Sync()
	h.fs.SyncDir("topics/00000000000000000000000000000000-0")
	h.boot()
	live := 0
	for _, p := range h.fs.Paths() {
		if strings.HasPrefix(p, "topics/00000000000000000000000000000000-0/") {
			t.Errorf("orphan survived start-up: %s", p)
		}
		if strings.HasPrefix(p, "topics/") {
			live++
		}
	}
	if live == 0 {
		t.Fatal("the live topic's files were removed too")
	}
}

func TestRetentionRunsOnItsTimer(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.RetentionCheckMs = 1000 })
	h.mustCreate("t", 1, "retention.ms", "60000", "segment.bytes", "1024")
	for i := 0; i < 40; i++ {
		h.produce("t", 0, record.Build(h.now.Wall, false, []record.SimpleRecord{{Value: make([]byte, 200)}}))
		h.advance(5000) // 200 s of data in all
	}
	h.tick()
	pr := h.fetch("t", 0, 0)
	if pr.ErrorCode != errOffsetOutOfRange || pr.LogStartOffset == 0 || pr.HighWatermark != 40 {
		t.Fatalf("after retention, fetch at offset 0: %+v", pr)
	}
	start := pr.LogStartOffset
	if start < 20 || start > 30 {
		t.Fatalf("log start %d: expected roughly the 28 records older than 60 s to be gone, less the active segment", start)
	}
	if got := h.readAll("t", 0, start); len(got) != 40-int(start) {
		t.Fatalf("%d batches readable from the new start %d", len(got), start)
	}
	if h.n.Stats.SegmentsRetentionFreed == 0 {
		t.Fatal("no segments counted as freed")
	}
	h.restart()
	if pr := h.fetch("t", 0, start); pr.LogStartOffset != start || pr.ErrorCode != 0 {
		t.Fatalf("log start after restart: %+v", pr)
	}
}

func TestDiskFailureIsNotAcknowledged(t *testing.T) {
	h := newHarness(t)
	h.mustCreate("t", 2)
	h.produce("t", 0, testBatch("ok", 1, 1))
	h.fs.FailSyncs = true
	if pr := h.produce("t", 0, testBatch("lost", 1, 2)); pr.ErrorCode != errKafkaStorageError || pr.BaseOffset != -1 {
		t.Fatalf("produce whose sync failed was answered %+v", pr)
	}
	h.fs.FailSyncs = false
	// The partition stays failed; the other partition is unaffected.
	if pr := h.produce("t", 0, testBatch("again", 1, 3)); pr.ErrorCode != errKafkaStorageError {
		t.Fatalf("produce to a failed partition: %d", pr.ErrorCode)
	}
	if pr := h.fetch("t", 0, 0); pr.ErrorCode != errKafkaStorageError {
		t.Fatalf("fetch from a failed partition: %d", pr.ErrorCode)
	}
	if pr := h.produce("t", 1, testBatch("fine", 1, 4)); pr.ErrorCode != 0 {
		t.Fatalf("healthy partition: %d", pr.ErrorCode)
	}
}

func TestAdminDescribeCalls(t *testing.T) {
	h := newHarness(t)
	id := h.mustCreate("b-topic", 3, "retention.ms", "1234")
	h.mustCreate("a-topic", 1)
	dc := &kmsg.DescribeClusterRequest{}
	dc.SetDefaults()
	cluster := call[*kmsg.DescribeClusterResponse](h, 2, dc)
	if cluster.ErrorCode != 0 || cluster.ClusterId != h.n.ClusterID() || len(cluster.Brokers) != 1 || cluster.Brokers[0].Port != 9092 {
		t.Errorf("describe cluster: %+v", cluster)
	}
	dtp := &kmsg.DescribeTopicPartitionsRequest{ResponsePartitionLimit: 2,
		Topics: []kmsg.DescribeTopicPartitionsRequestTopicRequest{{Name: "b-topic"}, {Name: "a-topic"}, {Name: "missing"}}}
	page := call[*kmsg.DescribeTopicPartitionsResponse](h, 0, dtp)
	if len(page.Topics) != 2 || *page.Topics[0].Name != "a-topic" || len(page.Topics[1].Partitions) != 1 ||
		page.NextCursor == nil || page.NextCursor.TopicName != "b-topic" || page.NextCursor.PartitionIndex != 1 {
		t.Fatalf("first page: %+v cursor %+v", page.Topics, page.NextCursor)
	}
	dtp.Cursor = &kmsg.DescribeTopicPartitionsRequestCursor{TopicName: "b-topic", PartitionIndex: 1}
	dtp.ResponsePartitionLimit = 100
	page = call[*kmsg.DescribeTopicPartitionsResponse](h, 0, dtp)
	if len(page.Topics) != 2 || page.Topics[0].TopicId != id || len(page.Topics[0].Partitions) != 2 || page.Topics[0].Partitions[0].PartitionIndex != 1 ||
		page.Topics[1].ErrorCode != errUnknownTopicOrPartition || page.NextCursor != nil {
		t.Fatalf("second page: %+v", page.Topics)
	}
	cfgs := call[*kmsg.DescribeConfigsResponse](h, 4, &kmsg.DescribeConfigsRequest{Resources: []kmsg.DescribeConfigsRequestDescribeConfigsResource{
		{ResourceType: 2, ResourceName: "b-topic"}, {ResourceType: 2, ResourceName: "missing"}, {ResourceType: 4, ResourceName: "1"}}})
	if cfgs.Results[1].ErrorCode != errUnknownTopicOrPartition || cfgs.Results[2].ErrorCode != errInvalidRequest {
		t.Errorf("describe configs errors: %+v", cfgs.Results[1:])
	}
	found := false
	for _, c := range cfgs.Results[0].Configs {
		if c.Name == "retention.ms" {
			found = *c.Value == "1234" && c.ConfigSource == 1
		} else if c.ConfigSource != 5 {
			t.Errorf("%s reported as an override", c.Name)
		}
	}
	if !found || len(cfgs.Results[0].Configs) != len(topicConfigNames) {
		t.Errorf("describe configs: %+v", cfgs.Results[0].Configs)
	}
	lpr := call[*kmsg.ListPartitionReassignmentsResponse](h, 0, &kmsg.ListPartitionReassignmentsRequest{TimeoutMs: 100})
	if lpr.ErrorCode != 0 || len(lpr.Topics) != 0 {
		t.Errorf("list partition reassignments: %+v", lpr)
	}
	for _, c := range []struct {
		version int16
		keyType int8
		want    int16
	}{{2, 0, 0}, {3, 0, 0}, {2, 1, errUnsupportedVersion}} {
		fc := call[*kmsg.FindCoordinatorResponse](h, c.version, &kmsg.FindCoordinatorRequest{Key: "g", KeyType: c.keyType})
		if fc.ErrorCode != c.want || (c.want == 0 && (fc.NodeId != 1 || fc.Port != 9092)) {
			t.Errorf("find coordinator v%d type %d: %+v", c.version, c.keyType, fc)
		}
	}
	fc := call[*kmsg.FindCoordinatorResponse](h, 6, &kmsg.FindCoordinatorRequest{CoordinatorKeys: []string{"g1", "g2"}})
	if len(fc.Coordinators) != 2 || fc.Coordinators[1].Key != "g2" || fc.Coordinators[1].NodeId != 1 || fc.Coordinators[1].ErrorCode != 0 {
		t.Errorf("batched find coordinator: %+v", fc.Coordinators)
	}
}

// TestIntervalFsyncPolicy: with fsync on a timer, acknowledgements do not wait for
// a sync (Kafka's default trade-off), and the timer does the syncing.
func TestIntervalFsyncPolicy(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Fsync, c.FsyncIntervalMs = FsyncInterval, 200 })
	h.mustCreate("t", 1)
	h.advance(200)
	h.tick() // the first interval syncs the metadata log, which holds the new topic
	before := h.fs.Syncs
	for i := 0; i < 5; i++ {
		if pr := h.produce("t", 0, testBatch("i", 2, int64(i))); pr.ErrorCode != 0 || pr.BaseOffset != int64(2*i) {
			t.Fatalf("produce %d: %+v", i, pr)
		}
	}
	if h.fs.Syncs != before {
		t.Fatalf("%d syncs happened before the interval elapsed", h.fs.Syncs-before)
	}
	if got := h.readAll("t", 0, 0); len(got) != 5 {
		t.Fatalf("acknowledged records not readable before the sync: %d batches", len(got))
	}
	h.advance(200)
	h.tick()
	if h.fs.Syncs != before+1 {
		t.Fatalf("interval sync: %d syncs, want 1", h.fs.Syncs-before)
	}
	h.advance(200)
	h.tick()
	if h.fs.Syncs != before+1 {
		t.Fatal("the timer synced a log that had nothing new")
	}
}
