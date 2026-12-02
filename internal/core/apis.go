package core

import (
	"fmt"
	"strings"

	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// api is one API key the broker serves and the versions it serves it at.
type api struct {
	key      int16
	min, max int16
	handle   func(n *Node, req *Request)
	why      string // where the version range comes from
}

// apis is the single source of truth for what the broker serves. The ApiVersions
// response, request dispatch, protocol/SUPPORTED.md and the tests are all derived
// from it. An entry is added only with its handler.
//
// The rule for a range: the minimum is the lowest version any client in the G1
// matrix was captured sending to real Kafka (protocol/captures); the maximum is
// the highest version whose semantics are implemented. Versions in between that
// no client happened to use are covered by the codec's round-trip tests.
var apis []api

func init() {
	apis = []api{
		{kmsg.KeyProduce, 7, 13, (*Node).handleProduce,
			"min: KafkaJS sends v7. max: v13, topic ids implemented. Kafka itself advertises 0-13 while rejecting 0-2, a workaround for old librdkafka releases (KAFKA-18659); the librdkafka 2.16.0 in the matrix passes every cell against 7-13, so the workaround is not copied."},
		{kmsg.KeyFetch, 11, 18, (*Node).handleFetch,
			"min: KafkaJS sends v11. max: v18; the fields added after v13 concern follower replicas and tiered storage, which a consumer fetch does not use."},
		{kmsg.KeyListOffsets, 3, 8, (*Node).handleListOffsets,
			"min: KafkaJS sends v3. max: v8 (max-timestamp and local-log-start lookups); v9 and later ask about tiered storage, which Heartwood does not have."},
		{kmsg.KeyMetadata, 6, 13, (*Node).handleMetadata,
			"min: KafkaJS sends v6. max: v13."},
		{kmsg.KeyOffsetCommit, 5, 10, (*Node).handleOffsetCommit,
			"min: KafkaJS sends v5. max: v10, commits by topic id implemented. The member-epoch semantics v9 added belong to the newer consumer protocol, which is not served; classic groups are unaffected."},
		{kmsg.KeyOffsetFetch, 4, 10, (*Node).handleOffsetFetch,
			"min: KafkaJS sends v4. max: v10: several groups per request (v8) and topic ids (v10) implemented."},
		{kmsg.KeyFindCoordinator, 2, 6, (*Node).handleFindCoordinator,
			"min: librdkafka and KafkaJS send v2. max: v6. Group coordinators only; librdkafka also decides whether it may use LZ4 from the presence of this key (docs/BUILD_NOTES.md, entry 3)."},
		{kmsg.KeyJoinGroup, 5, 9, (*Node).handleJoinGroup,
			"min: librdkafka and KafkaJS send v5. max: v9. Static membership (group.instance.id) is carried but not given its special treatment: such a member is an ordinary member."},
		{kmsg.KeyHeartbeat, 3, 4, (*Node).handleHeartbeat,
			"min: librdkafka and KafkaJS send v3. max: v4."},
		{kmsg.KeyLeaveGroup, 1, 5, (*Node).handleLeaveGroup,
			"min: librdkafka sends v1. max: v5."},
		{kmsg.KeySyncGroup, 3, 5, (*Node).handleSyncGroup,
			"min: librdkafka and KafkaJS send v3. max: v5."},
		{kmsg.KeyDescribeGroups, 6, 6, (*Node).handleDescribeGroups,
			"v6 only: sent by kafka-consumer-groups --describe."},
		{kmsg.KeyListGroups, 4, 5, (*Node).handleListGroups,
			"v4-v5: the versions the Java admin client uses to list groups with their state and type. Not exercised by a matrix cell; covered by unit tests."},
		{kmsg.KeyApiVersions, 0, 5, (*Node).handleApiVersions,
			"all versions: clients fall back to low versions of this one request during negotiation (KIP-511). Captured: v2 to v5."},
		{kmsg.KeyCreateTopics, 3, 7, (*Node).handleCreateTopics,
			"min: KafkaJS sends v3. max: v7."},
		{kmsg.KeyDeleteTopics, 1, 6, (*Node).handleDeleteTopics,
			"min: KafkaJS sends v1. max: v6, deletion by topic id implemented."},
		{kmsg.KeyInitProducerId, 1, 5, (*Node).handleInitProducerId,
			"min: KafkaJS sends v1. max: v5 (v6 is marked unstable upstream). Idempotent producers only: a transactional id is answered with UNSUPPORTED_VERSION."},
		{kmsg.KeyOffsetForLeaderEpoch, 4, 4, (*Node).handleOffsetForLeaderEpoch,
			"v4 only: sent by the Java consumer to validate its position after a leader epoch change, which every restart of this broker is."},
		{kmsg.KeyDescribeConfigs, 4, 4, (*Node).handleDescribeConfigs,
			"v4 only: sent by kafka-topics --describe. Topic resources only."},
		{kmsg.KeyListPartitionReassignments, 0, 0, (*Node).handleListPartitionReassignments,
			"v0 only: sent by kafka-topics --describe. There are never reassignments in progress, so the answer is always empty."},
		{kmsg.KeyDescribeCluster, 2, 2, (*Node).handleDescribeCluster,
			"v2 only: sent by the Java admin client."},
		{kmsg.KeyDescribeTopicPartitions, 0, 0, (*Node).handleDescribeTopicPartitions,
			"v0 only: sent by kafka-topics --describe."},
	}
}

func lookup(key int16) *api {
	for i := range apis {
		if apis[i].key == key {
			return &apis[i]
		}
	}
	return nil
}

// Serves reports whether the broker serves the given version of an API.
func Serves(key, version int16) bool {
	a := lookup(key)
	return a != nil && version >= a.min && version <= a.max
}

// ServedAPI describes one served API, for documentation and tests.
type ServedAPI struct {
	Key      int16
	Name     string
	Min, Max int16
	Why      string
}

// ServedAPIs lists what the broker serves, in key order.
func ServedAPIs() []ServedAPI {
	out := make([]ServedAPI, len(apis))
	for i, a := range apis {
		out[i] = ServedAPI{a.key, apiName(a.key), a.min, a.max, a.why}
	}
	return out
}

// SupportedMarkdown renders the served-API table committed as protocol/SUPPORTED.md.
func SupportedMarkdown() string {
	var b strings.Builder
	b.WriteString("# API keys and versions Heartwood serves\n\n")
	b.WriteString("Generated from the handler table in `internal/core/apis.go` by `heartwood api-versions --markdown`. Do not edit.\n")
	b.WriteString("This is exactly what the broker's ApiVersions response advertises; a test fails if the three ever differ.\n\n")
	b.WriteString("| Key | API | Served versions | Kafka 4.4.0 defines | Where the range comes from |\n|---:|---|---|---|---|\n")
	for _, a := range ServedAPIs() {
		def, _ := kmsg.LookupAPI(a.Key)
		fmt.Fprintf(&b, "| %d | %s | %d-%d | %d-%d | %s |\n", a.Key, a.Name, a.Min, a.Max, def.MinVersion, def.MaxVersion, a.Why)
	}
	return b.String()
}

func (n *Node) dispatch(req *Request) {
	a := lookup(req.Key)
	if a == nil {
		// ParseRequest admits only served APIs; a request built by hand in a test
		// or the simulator could still get here.
		n.out = append(n.out, Output{Conn: req.Conn, Kind: Close})
		return
	}
	a.handle(n, req)
}

func (n *Node) handleApiVersions(req *Request) {
	body := req.Body.(*kmsg.ApiVersionsRequest)
	resp := &kmsg.ApiVersionsResponse{}
	resp.SetDefaults()
	for _, a := range apis {
		resp.ApiKeys = append(resp.ApiKeys, kmsg.ApiVersionsResponseApiVersion{ApiKey: a.key, MinVersion: a.min, MaxVersion: a.max})
	}
	switch {
	case req.Unsupported:
		resp.ErrorCode = errUnsupportedVersion
	case req.Version >= 5 && body.ClusterId != nil && *body.ClusterId != n.clusterID,
		req.Version >= 5 && body.NodeId >= 0 && body.NodeId != n.cfg.NodeID:
		// KIP-1242: the client believes it is talking to another cluster or node.
		resp.ErrorCode = errRebootstrapRequired
	}
	n.reply(req, resp)
}
