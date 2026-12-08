package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
	"github.com/fahranalam04-cmd/heartwood/internal/kclient"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

func httpGet(t *testing.T, url string) (int, []byte) {
	t.Helper()
	cl := http.Client{Timeout: 10 * time.Second}
	resp, err := cl.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, body
}

func httpJSON(t *testing.T, method, url string, in any, out any) {
	t.Helper()
	var body io.Reader
	if in != nil {
		b, _ := json.Marshal(in)
		body = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, url, body)
	cl := http.Client{Timeout: 15 * time.Second}
	resp, err := cl.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if err := json.Unmarshal(raw, out); err != nil {
		t.Fatalf("%s %s: %v in %s", method, url, err, raw)
	}
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// metricLine is one sample of the text exposition format: name, optional labels
// in braces, a value.
var metricLine = regexp.MustCompile(`^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{([a-zA-Z_][a-zA-Z0-9_]*="(\\.|[^"\\])*"(,[a-zA-Z_][a-zA-Z0-9_]*="(\\.|[^"\\])*")*)?\})? (-?[0-9.e+-]+|\+Inf|NaN)$`)

// parseMetrics checks the exposition format strictly (every sample is well formed
// and belongs to a family declared by HELP and TYPE before it) and returns the
// samples by their full name with labels.
func parseMetrics(t *testing.T, text []byte) map[string]float64 {
	t.Helper()
	declared := map[string]string{}
	out := map[string]float64{}
	sc := bufio.NewScanner(bytes.NewReader(text))
	for sc.Scan() {
		line := sc.Text()
		if f, ok := strings.CutPrefix(line, "# TYPE "); ok {
			name, kind, _ := strings.Cut(f, " ")
			declared[name] = kind
			continue
		}
		if strings.HasPrefix(line, "# HELP ") {
			continue
		}
		m := metricLine.FindStringSubmatch(line)
		if m == nil {
			t.Fatalf("not a valid sample line: %q", line)
		}
		family := m[1]
		if declared[family] == "" {
			base := strings.TrimSuffix(strings.TrimSuffix(strings.TrimSuffix(family, "_bucket"), "_sum"), "_count")
			if declared[base] != "histogram" {
				t.Fatalf("sample %q has no TYPE line before it", line)
			}
		}
		v, err := strconv.ParseFloat(strings.Replace(m[len(m)-1], "+Inf", "Inf", 1), 64)
		if err != nil {
			t.Fatalf("bad value in %q", line)
		}
		out[m[1]+m[2]] = v
	}
	return out
}

// TestAdminSingleNode exercises the admin listener of a single-node broker: health,
// readiness, the metrics a scrape returns, and the console's API (overview,
// produce, live tail), against what a Kafka client did to the broker.
func TestAdminSingleNode(t *testing.T) {
	cc := core.DefaultConfig()
	cc.GroupInitialRebalanceDelayMs = 0
	port := freePorts(t, 1)[0]
	cc.AdvertisedPort = int32(port) // as `heartwood start` does: clients are told the listen address
	srv, err := Start(Config{Listen: fmt.Sprintf("127.0.0.1:%d", port), DataDir: t.TempDir(), Core: cc, Logger: testLogger(),
		AdminListen: "127.0.0.1:0", Version: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	base := "http://" + srv.AdminAddr().String()

	if code, body := httpGet(t, base+"/healthz"); code != 200 {
		t.Fatalf("/healthz: %d %s", code, body)
	}
	waitUntil(t, "readiness", func() bool { code, _ := httpGet(t, base+"/readyz"); return code == 200 })

	// A topic, created by a Kafka client.
	c := dial(t, srv)
	c.send(7, &kmsg.CreateTopicsRequest{TimeoutMs: 5000, Topics: []kmsg.CreateTopicsRequestCreatableTopic{{Name: "orders", NumPartitions: 2, ReplicationFactor: 1}}})
	var ct kmsg.CreateTopicsResponse
	c.recv(kmsg.KeyCreateTopics, 7, &ct)
	if ct.Topics[0].ErrorCode != 0 {
		t.Fatalf("create topic: error %d", ct.Topics[0].ErrorCode)
	}

	// Three records through the console's produce form.
	for i := 0; i < 3; i++ {
		var res struct {
			Offset int64  `json:"offset"`
			Error  string `json:"error"`
		}
		key := fmt.Sprintf("k%d", i)
		httpJSON(t, "POST", base+"/api/produce", map[string]any{"topic": "orders", "partition": 1, "key": key, "value": fmt.Sprintf("value %d", i)}, &res)
		if res.Error != "" || res.Offset != int64(i) {
			t.Fatalf("produce %d: offset %d, error %q", i, res.Offset, res.Error)
		}
	}
	// And read back through the live tail, from the start and from "near the end".
	var tail struct {
		Records []tailRecord `json:"records"`
		Next    int64        `json:"next_offset"`
		Error   string       `json:"error"`
	}
	httpJSON(t, "GET", base+"/api/tail?topic=orders&partition=1&offset=0", nil, &tail)
	if tail.Error != "" || len(tail.Records) != 3 || tail.Next != 3 || tail.Records[2].Key != "k2" || tail.Records[2].Value != "value 2" {
		t.Fatalf("tail: %+v", tail)
	}
	httpJSON(t, "GET", base+"/api/tail?topic=orders&partition=1&offset=-1", nil, &tail)
	if len(tail.Records) != 3 || tail.Records[0].Offset != 0 {
		t.Fatalf("tail from the end: %+v", tail)
	}

	// A consumer group that committed offset 1 of partition 1: lag 2.
	kc := kclient.New("admin-test")
	defer kc.Close()
	ctx := context.Background()
	commit := &kmsg.OffsetCommitRequest{}
	commit.SetDefaults()
	commit.GroupId, commit.GenerationIdOrMemberEpoch, commit.MemberId = "billing", -1, ""
	commit.Topics = []kmsg.OffsetCommitRequestTopic{{Name: "orders", Partitions: []kmsg.OffsetCommitRequestPartition{{PartitionIndex: 1, CommittedOffset: 1, CommittedLeaderEpoch: -1}}}}
	waitUntil(t, "an offset commit", func() bool {
		resp, err := kc.Do(ctx, srv.Addr().String(), kmsg.KeyOffsetCommit, 8, commit)
		if err != nil {
			t.Fatal(err)
		}
		r := resp.(*kmsg.OffsetCommitResponse)
		return len(r.Topics) == 1 && r.Topics[0].Partitions[0].ErrorCode == 0
	})

	var ov overview
	httpJSON(t, "GET", base+"/api/overview", nil, &ov)
	if !ov.Ready || ov.NodeID != 1 || len(ov.Brokers) != 1 || len(ov.Errors) != 0 {
		t.Fatalf("overview: %+v", ov)
	}
	var orders *topicView
	for i := range ov.Topics {
		if ov.Topics[i].Name == "orders" {
			orders = &ov.Topics[i]
		}
	}
	if orders == nil || len(orders.Partitions) != 2 || orders.Partitions[1].HighWatermark != 3 || orders.Partitions[0].HighWatermark != 0 ||
		orders.Partitions[1].Leader != 1 || orders.Partitions[1].LogStart != 0 {
		t.Fatalf("overview of the topic: %+v", orders)
	}
	if len(ov.Groups) != 1 || ov.Groups[0].ID != "billing" || len(ov.Groups[0].Offsets) != 1 || ov.Groups[0].Offsets[0].Lag != 2 || ov.Groups[0].TotalLag != 2 {
		t.Fatalf("overview of the groups: %+v", ov.Groups)
	}

	// The metrics agree.
	code, body := httpGet(t, base+"/metrics")
	if code != 200 {
		t.Fatalf("/metrics: %d", code)
	}
	m := parseMetrics(t, body)
	want := map[string]float64{
		`heartwood_ready`: 1,
		`heartwood_high_watermark{raft_group="orders-1",topic="orders",partition="1",node="1"}`:   3,
		`heartwood_consumer_group_lag{group="billing",topic="orders",partition="1"}`:              2,
		`heartwood_consumer_group_committed_offset{group="billing",topic="orders",partition="1"}`: 1,
		`heartwood_raft_is_leader{raft_group="metadata",topic="",partition="-1",node="1"}`:        1,
		`heartwood_request_duration_seconds_count{api="CreateTopics"}`:                            1,
		`heartwood_request_duration_seconds_bucket{api="CreateTopics",le="+Inf"}`:                 1,
		`heartwood_log_end_offset{raft_group="orders-1",topic="orders",partition="1",node="1"}`:   3,
		`heartwood_requests_total{api="CreateTopics"}`:                                            1,
	}
	for k, v := range want {
		if got, ok := m[k]; !ok || got != v {
			t.Errorf("metric %s = %v (present: %v), want %v", k, got, ok, v)
		}
	}
	for _, k := range []string{`heartwood_requests_total{api="Produce"}`, `heartwood_requests_total{api="Fetch"}`, `heartwood_client_received_bytes_total`,
		`heartwood_client_sent_bytes_total`, `heartwood_log_size_bytes{raft_group="orders-1",topic="orders",partition="1",node="1"}`,
		`heartwood_batches_appended_total`} {
		if m[k] <= 0 {
			t.Errorf("metric %s = %v, want more than 0", k, m[k])
		}
	}
	if t.Failed() {
		t.Logf("metrics:\n%s", body)
	}
}

// TestAdminCluster runs three servers with admin listeners: each becomes ready,
// and the console on any node shows the whole cluster and can produce to a
// partition whose leader is another node.
func TestAdminCluster(t *testing.T) {
	c := &testCluster{t: t, ports: freePorts(t, 6), nodes: make([]*Server, 3), admin: true}
	for i := 0; i < 3; i++ {
		c.dirs = append(c.dirs, t.TempDir())
	}
	for i := 0; i < 3; i++ {
		c.start(i)
	}
	defer func() {
		for i := range c.nodes {
			c.stop(i)
		}
	}()
	urls := func() []string {
		var out []string
		for _, n := range c.nodes {
			out = append(out, "http://"+n.AdminAddr().String())
		}
		return out
	}
	for i, u := range urls() {
		waitUntil(t, fmt.Sprintf("node %d to be ready", i+1), func() bool { code, _ := httpGet(t, u+"/readyz"); return code == 200 })
	}
	var controller int32
	c.waitFor("the topic to be created", func() bool {
		controller, _ = c.metadata("spread")
		if controller < 1 {
			return false
		}
		req := &kmsg.CreateTopicsRequest{}
		req.SetDefaults()
		req.TimeoutMs = 5000
		req.Topics = []kmsg.CreateTopicsRequestCreatableTopic{{Name: "spread", NumPartitions: 3, ReplicationFactor: 3}}
		var resp kmsg.CreateTopicsResponse
		c.call(int(controller-1), 5, req, &resp)
		return len(resp.Topics) == 1 && (resp.Topics[0].ErrorCode == 0 || resp.Topics[0].ErrorCode == 36)
	})
	// Every partition has a leader, and every node's console says the same.
	var leaders [3]int32
	c.waitFor("leaders for every partition", func() bool {
		var ov overview
		httpJSON(t, "GET", urls()[0]+"/api/overview", nil, &ov)
		for _, tv := range ov.Topics {
			if tv.Name == "spread" && len(tv.Partitions) == 3 {
				for i, p := range tv.Partitions {
					if p.Leader < 1 || p.HighWatermark < 0 {
						return false
					}
					leaders[i] = p.Leader
				}
				return len(ov.Brokers) == 3
			}
		}
		return false
	})
	// Produce through each node's console to every partition, wherever its leader is.
	for i, u := range urls() {
		for p := int32(0); p < 3; p++ {
			c.waitFor("a produce through the console", func() bool {
				var res struct {
					Offset int64  `json:"offset"`
					Error  string `json:"error"`
				}
				httpJSON(t, "POST", u+"/api/produce", map[string]any{"topic": "spread", "partition": p, "value": fmt.Sprintf("from node %d", i+1)}, &res)
				return res.Error == ""
			})
		}
	}
	c.waitFor("every node's console to show three records per partition", func() bool {
		for _, u := range urls() {
			var ov overview
			httpJSON(t, "GET", u+"/api/overview", nil, &ov)
			for _, tv := range ov.Topics {
				if tv.Name != "spread" {
					continue
				}
				for _, p := range tv.Partitions {
					if p.HighWatermark != 3 {
						return false
					}
				}
			}
		}
		return true
	})
	// Metrics on each node: exactly one node leads each partition.
	for p := 0; p < 3; p++ {
		leading := 0
		for i, u := range urls() {
			_, body := httpGet(t, u+"/metrics")
			m := parseMetrics(t, body)
			key := fmt.Sprintf(`heartwood_raft_is_leader{raft_group="spread-%d",topic="spread",partition="%d",node="%d"}`, p, p, i+1)
			v, ok := m[key]
			if !ok {
				t.Fatalf("node %d has no %s", i+1, key)
			}
			leading += int(v)
		}
		if leading != 1 {
			t.Errorf("partition %d: %d nodes say they lead it", p, leading)
		}
	}
}
