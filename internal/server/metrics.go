package server

import (
	"fmt"
	"io"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// The metrics endpoint (docs/DESIGN.md 10.1) in Prometheus's text exposition
// format, version 0.0.4, written by hand: the broker takes no dependency for it.
// Counters the host owns (requests, latencies, bytes) live here; everything about
// logs, Raft groups and consumer groups is read from the core on its own loop at
// scrape time, so a scrape never races the state machine.

// latencyBuckets are the upper bounds, in seconds, of the request-latency histogram.
var latencyBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

type apiStats struct {
	count   uint64
	sum     float64
	buckets []uint64 // cumulative counts are computed when written out
}

type metrics struct {
	mu   sync.Mutex
	apis map[int16]*apiStats

	bytesIn, bytesOut         atomic.Uint64 // client connections, whole frames
	peerBytesIn, peerBytesOut atomic.Uint64 // links between nodes
	connsOpened, connsClosed  atomic.Uint64
	peerDrops                 atomic.Uint64 // peer messages dropped because a link was down or full
}

func newMetrics() *metrics { return &metrics{apis: map[int16]*apiStats{}} }

// observe records one answered request: the time from its last byte arriving to
// its answer being handed to the connection's writer.
func (m *metrics) observe(key int16, d time.Duration) {
	sec := d.Seconds()
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.apis[key]
	if a == nil {
		a = &apiStats{buckets: make([]uint64, len(latencyBuckets))}
		m.apis[key] = a
	}
	a.count++
	a.sum += sec
	for i, le := range latencyBuckets {
		if sec <= le {
			a.buckets[i]++
			break
		}
	}
}

// snapshot is what the loop reports about the core at scrape time.
type snapshot struct {
	nodeID   int32
	voters   []int32
	cluster  string
	groups   []groupSnap
	cgroups  []core.GroupView
	stats    core.Stats
	conns    int
	captured time.Time
}

type groupSnap struct {
	name, topic                  string
	partition                    int32
	role                         string
	leader, term                 int32
	ready, failed                bool
	hw, start, end, synced, size int64
	segments                     int
	lastEpoch                    int32
	compacted                    bool
}

func takeSnapshot(s *Server) snapshot {
	n := s.node
	sn := snapshot{nodeID: s.cfg.Core.NodeID, voters: n.Voters(), cluster: n.ClusterID(), cgroups: n.ConsumerGroups(),
		stats: n.Stats, conns: len(s.conns), captured: time.Now()}
	for _, g := range n.Groups() {
		sn.groups = append(sn.groups, groupSnap{name: g.Name(), topic: g.Topic, partition: g.Partition, role: g.Role,
			leader: g.Leader, term: g.Term, ready: g.Ready, failed: g.Failed, hw: g.HighWatermark,
			start: g.Log.Start(), end: g.Log.End(), synced: g.Log.Synced(), size: g.Log.Size(), segments: g.Log.Segments(),
			lastEpoch: g.Log.LastEpoch(), compacted: g.Compacted})
	}
	return sn
}

// readiness says whether this node is ready for clients: every Raft group it holds
// has a leader it knows of, a group it leads has committed its own marker, and no
// group has failed. A node that has just restarted is not ready until it has heard
// from the leader of every group, which is what a rolling restart waits for.
func (sn snapshot) readiness() (bool, string) {
	if len(sn.groups) == 0 {
		return false, "the metadata log is not open"
	}
	for _, g := range sn.groups {
		switch {
		case g.failed:
			return false, g.name + " has failed (see the log)"
		case g.leader < 1:
			return false, g.name + " has no known leader"
		case g.role == "leader" && !g.ready:
			return false, g.name + ": this node leads it and has not yet committed its first entry"
		}
	}
	return true, fmt.Sprintf("ready: %d Raft groups, each with a leader", len(sn.groups))
}

// promWriter writes one metric family at a time.
type promWriter struct {
	w    io.Writer
	err  error
	seen map[string]bool
}

func (p *promWriter) family(name, kind, help string) {
	if p.seen[name] {
		return
	}
	p.seen[name] = true
	p.printf("# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
}

func (p *promWriter) sample(name string, labels []string, value float64) {
	var b strings.Builder
	b.WriteString(name)
	if len(labels) > 0 {
		b.WriteByte('{')
		for i := 0; i+1 < len(labels); i += 2 {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(labels[i])
			b.WriteString(`="`)
			b.WriteString(escapeLabel(labels[i+1]))
			b.WriteByte('"')
		}
		b.WriteByte('}')
	}
	b.WriteByte(' ')
	b.WriteString(formatFloat(value))
	b.WriteByte('\n')
	p.printf("%s", b.String())
}

func (p *promWriter) printf(format string, args ...any) {
	if p.err == nil {
		_, p.err = fmt.Fprintf(p.w, format, args...)
	}
}

func escapeLabel(s string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(s)
}

func formatFloat(v float64) string {
	if v == float64(int64(v)) && v < 1e15 && v > -1e15 {
		return strconv.FormatInt(int64(v), 10)
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

func apiLabel(key int16) string {
	if a, ok := kmsg.LookupAPI(key); ok {
		return a.Name
	}
	return strconv.Itoa(int(key))
}

// writeMetrics writes every metric. sn is the core's state, taken on the loop.
func (s *Server) writeMetrics(w io.Writer, sn snapshot) error {
	p := &promWriter{w: w, seen: map[string]bool{}}
	m := s.metrics
	node := strconv.Itoa(int(sn.nodeID))

	p.family("heartwood_build_info", "gauge", "Always 1; the labels say which build is running.")
	p.sample("heartwood_build_info", []string{"version", s.cfg.Version, "go_version", runtime.Version()}, 1)
	p.family("heartwood_node_id", "gauge", "This node's id.")
	p.sample("heartwood_node_id", nil, float64(sn.nodeID))
	p.family("heartwood_cluster_nodes", "gauge", "Nodes in the cluster's fixed list (1 for a single-node broker).")
	p.sample("heartwood_cluster_nodes", nil, float64(len(sn.voters)))
	p.family("heartwood_start_time_seconds", "gauge", "When this process started, in seconds since the Unix epoch.")
	p.sample("heartwood_start_time_seconds", nil, float64(s.start.UnixMilli())/1000)
	ready, _ := sn.readiness()
	p.family("heartwood_ready", "gauge", "1 if /readyz would answer 200: every Raft group on this node has a known leader.")
	p.sample("heartwood_ready", nil, boolValue(ready))

	// Requests, by API, measured by the host.
	m.mu.Lock()
	keys := make([]int, 0, len(m.apis))
	for k := range m.apis {
		keys = append(keys, int(k))
	}
	sort.Ints(keys)
	type row struct {
		name  string
		stats apiStats
	}
	var rows []row
	for _, k := range keys {
		a := m.apis[int16(k)]
		rows = append(rows, row{apiLabel(int16(k)), apiStats{count: a.count, sum: a.sum, buckets: append([]uint64(nil), a.buckets...)}})
	}
	m.mu.Unlock()
	p.family("heartwood_requests_total", "counter", "Client requests answered (or released, for acks=0), by API.")
	for _, r := range rows {
		p.sample("heartwood_requests_total", []string{"api", r.name}, float64(r.stats.count))
	}
	p.family("heartwood_request_duration_seconds", "histogram", "Time from a request's last byte arriving to its answer going to the connection's writer, by API. A long-poll Fetch counts its wait.")
	for _, r := range rows {
		cum := uint64(0)
		for i, le := range latencyBuckets {
			cum += r.stats.buckets[i]
			p.sample("heartwood_request_duration_seconds_bucket", []string{"api", r.name, "le", formatFloat(le)}, float64(cum))
		}
		p.sample("heartwood_request_duration_seconds_bucket", []string{"api", r.name, "le", "+Inf"}, float64(r.stats.count))
		p.sample("heartwood_request_duration_seconds_sum", []string{"api", r.name}, r.stats.sum)
		p.sample("heartwood_request_duration_seconds_count", []string{"api", r.name}, float64(r.stats.count))
	}

	p.family("heartwood_client_received_bytes_total", "counter", "Bytes of request frames read from client connections.")
	p.sample("heartwood_client_received_bytes_total", nil, float64(m.bytesIn.Load()))
	p.family("heartwood_client_sent_bytes_total", "counter", "Bytes of response frames written to client connections.")
	p.sample("heartwood_client_sent_bytes_total", nil, float64(m.bytesOut.Load()))
	p.family("heartwood_peer_received_bytes_total", "counter", "Bytes of frames read from the other nodes.")
	p.sample("heartwood_peer_received_bytes_total", nil, float64(m.peerBytesIn.Load()))
	p.family("heartwood_peer_sent_bytes_total", "counter", "Bytes of frames written to the other nodes.")
	p.sample("heartwood_peer_sent_bytes_total", nil, float64(m.peerBytesOut.Load()))
	p.family("heartwood_peer_messages_dropped_total", "counter", "Messages to other nodes dropped because the link was down or its queue full (Raft retries).")
	p.sample("heartwood_peer_messages_dropped_total", nil, float64(m.peerDrops.Load()))
	p.family("heartwood_client_connections", "gauge", "Client connections open now.")
	p.sample("heartwood_client_connections", nil, float64(sn.conns))
	p.family("heartwood_client_connections_opened_total", "counter", "Client connections accepted.")
	p.sample("heartwood_client_connections_opened_total", nil, float64(m.connsOpened.Load()))

	// The core's own counters.
	st := sn.stats
	for _, c := range []struct {
		name, help string
		v          uint64
	}{
		{"heartwood_batches_appended_total", "Record batches appended to a log as its leader (client batches and the broker's own records).", st.BatchesAppended},
		{"heartwood_appended_bytes_total", "Bytes of record batches appended as a leader.", st.BytesAppended},
		{"heartwood_batches_replicated_total", "Record batches appended as a follower.", st.BatchesReplicated},
		{"heartwood_follower_truncations_total", "Conflicting log suffixes removed as a follower.", st.Truncations},
		{"heartwood_log_syncs_total", "fsync calls on logs.", st.Syncs},
		{"heartwood_fetches_parked_total", "Fetch requests that waited (long poll) for data.", st.FetchesParked},
		{"heartwood_retention_segments_removed_total", "Log segments removed by retention.", st.SegmentsRetentionFreed},
	} {
		p.family(c.name, "counter", c.help)
		p.sample(c.name, nil, float64(c.v))
	}

	// Logs and Raft groups, as this node holds them.
	type gauge struct {
		name, help string
		v          func(g groupSnap) float64
	}
	gauges := []gauge{
		{"heartwood_log_size_bytes", "Bytes of segment files in the log.", func(g groupSnap) float64 { return float64(g.size) }},
		{"heartwood_log_segments", "Segment files in the log.", func(g groupSnap) float64 { return float64(g.segments) }},
		{"heartwood_log_start_offset", "First offset the log still holds.", func(g groupSnap) float64 { return float64(g.start) }},
		{"heartwood_log_end_offset", "Offset the next appended record would get.", func(g groupSnap) float64 { return float64(g.end) }},
		{"heartwood_log_synced_offset", "Offset below which the log is durable on this node.", func(g groupSnap) float64 { return float64(g.synced) }},
		{"heartwood_high_watermark", "Offset below which records are committed, as this node knows it (a follower learns it from the leader).", func(g groupSnap) float64 { return float64(g.hw) }},
		{"heartwood_raft_term", "Current Raft term of the group on this node (the partition's leader epoch).", func(g groupSnap) float64 { return float64(g.term) }},
		{"heartwood_raft_leader_id", "Leader of the group as this node believes, -1 if unknown.", func(g groupSnap) float64 { return float64(g.leader) }},
		{"heartwood_raft_is_leader", "1 if this node leads the group.", func(g groupSnap) float64 { return boolValue(g.role == "leader") }},
		{"heartwood_raft_leader_ready", "1 if this node leads the group and has committed an entry of its own term.", func(g groupSnap) float64 { return boolValue(g.role == "leader" && g.ready) }},
		{"heartwood_partition_failed", "1 if the group's log has failed on this node (a disk error); it then refuses requests.", func(g groupSnap) float64 { return boolValue(g.failed) }},
	}
	for _, gg := range gauges {
		p.family(gg.name, "gauge", gg.help+` The metadata log is raft_group="metadata".`)
		for _, g := range sn.groups {
			p.sample(gg.name, []string{"raft_group", g.name, "topic", g.topic, "partition", strconv.Itoa(int(g.partition)), "node", node}, gg.v(g))
		}
	}

	// Consumer groups this node coordinates, and their lag against this node's
	// view of each partition's high watermark.
	hw := map[string]int64{}
	for _, g := range sn.groups {
		hw[g.name] = g.hw
	}
	p.family("heartwood_consumer_group_members", "gauge", "Members of a consumer group this node coordinates.")
	for _, cg := range sn.cgroups {
		p.sample("heartwood_consumer_group_members", []string{"group", cg.ID, "state", cg.State}, float64(len(cg.Members)))
	}
	p.family("heartwood_consumer_group_generation", "gauge", "Generation of a consumer group this node coordinates.")
	for _, cg := range sn.cgroups {
		p.sample("heartwood_consumer_group_generation", []string{"group", cg.ID}, float64(cg.Generation))
	}
	p.family("heartwood_consumer_group_committed_offset", "gauge", "Committed offset of a consumer group, by partition.")
	p.family("heartwood_consumer_group_lag", "gauge", "High watermark minus committed offset, by partition, as this node (the group's coordinator) knows the high watermark.")
	for _, cg := range sn.cgroups {
		for _, o := range cg.Offsets {
			labels := []string{"group", cg.ID, "topic", o.Topic, "partition", strconv.Itoa(int(o.Partition))}
			p.sample("heartwood_consumer_group_committed_offset", labels, float64(o.Offset))
			if h, ok := hw[fmt.Sprintf("%s-%d", o.Topic, o.Partition)]; ok {
				p.sample("heartwood_consumer_group_lag", labels, float64(max(h-o.Offset, 0)))
			}
		}
	}
	return p.err
}

func boolValue(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
