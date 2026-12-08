package server

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// freePorts reserves n loopback ports by listening and closing. Another process
// could take one in between; on a developer machine or a CI runner that is rare
// enough for a test.
func freePorts(t *testing.T, n int) []int {
	t.Helper()
	var ports []int
	var held []net.Listener
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, ln)
		ports = append(ports, ln.Addr().(*net.TCPAddr).Port)
	}
	for _, ln := range held {
		ln.Close()
	}
	return ports
}

type testCluster struct {
	t     *testing.T
	dirs  []string
	ports []int // client ports, then peer ports
	nodes []*Server
	admin bool // give each node an admin listener on a free port
	// peerAddr, if set, is the address node from (0-based) dials to reach node to;
	// by default it is to's own peer port.
	peerAddr func(from, to int) string
}

func (c *testCluster) start(i int) {
	c.t.Helper()
	n := len(c.dirs)
	cc := core.DefaultConfig()
	cc.NodeID = int32(i + 1)
	cc.ElectionTimeoutMs, cc.HeartbeatMs = 200, 40
	cc.OffsetsPartitions, cc.GroupInitialRebalanceDelayMs = 2, 0
	peers := map[int32]string{}
	listen := fmt.Sprintf("127.0.0.1:%d", c.ports[n+i])
	for j := 0; j < n; j++ {
		cc.Peers = append(cc.Peers, core.Peer{ID: int32(j + 1), Host: "127.0.0.1", Port: int32(c.ports[j])})
		peers[int32(j+1)] = fmt.Sprintf("127.0.0.1:%d", c.ports[n+j])
		if c.peerAddr != nil && j != i {
			peers[int32(j+1)] = c.peerAddr(i, j)
		}
	}
	cc.AdvertisedHost, cc.AdvertisedPort = "127.0.0.1", int32(c.ports[i])
	admin := ""
	if c.admin {
		admin = "127.0.0.1:0"
	}
	srv, err := Start(Config{Listen: fmt.Sprintf("127.0.0.1:%d", c.ports[i]), DataDir: c.dirs[i], Core: cc, MaxRequestBytes: 4 << 20,
		PeerListen: listen, PeerAddrs: peers, Logger: testLogger(), AdminListen: admin, Version: "test"})
	if err != nil {
		c.t.Fatalf("starting node %d: %v", i+1, err)
	}
	c.nodes[i] = srv
}

func (c *testCluster) stop(i int) {
	if c.nodes[i] != nil {
		c.nodes[i].Close()
		c.nodes[i] = nil
	}
}

// call sends one request to node i on a fresh connection and decodes the answer.
func (c *testCluster) call(i int, version int16, req, resp kmsg.Message) {
	c.t.Helper()
	cl := dial(c.t, c.nodes[i])
	defer cl.nc.Close()
	cl.send(version, req)
	cl.recv(req.(interface{ APIKey() int16 }).APIKey(), version, resp)
}

// metadata asks a running node for the controller and the leader of partition 0
// of a topic (-1 if it has none).
func (c *testCluster) metadata(topic string) (controller, leader int32) {
	c.t.Helper()
	for i, srv := range c.nodes {
		if srv == nil {
			continue
		}
		req := &kmsg.MetadataRequest{}
		req.SetDefaults()
		req.Topics = nil
		var resp kmsg.MetadataResponse
		c.call(i, 12, req, &resp)
		leader = -1
		for _, t := range resp.Topics {
			if t.Name != nil && *t.Name == topic && t.ErrorCode == 0 && len(t.Partitions) > 0 && t.Partitions[0].ErrorCode == 0 {
				leader = t.Partitions[0].LeaderId
			}
		}
		return resp.ControllerId, leader
	}
	c.t.Fatal("no node is running")
	return -1, -1
}

func (c *testCluster) waitFor(what string, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			c.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestThreeNodeCluster runs three real servers on loopback: a topic is created
// through the controller, records are produced with acks=all, the partition's
// leader is stopped, a new leader takes over and accepts more, and every record is
// read back from it in order. The stopped node then rejoins.
func TestThreeNodeCluster(t *testing.T) {
	c := &testCluster{t: t, ports: freePorts(t, 6), nodes: make([]*Server, 3)}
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
	const topic = "replicated"
	var controller, leader int32
	c.waitFor("a metadata leader", func() bool { controller, _ = c.metadata(topic); return controller >= 1 })
	c.waitFor("the topic to be created", func() bool {
		controller, _ = c.metadata(topic)
		if controller < 1 || c.nodes[controller-1] == nil {
			return false
		}
		req := &kmsg.CreateTopicsRequest{}
		req.SetDefaults()
		req.TimeoutMs = 5000
		req.Topics = []kmsg.CreateTopicsRequestCreatableTopic{{Name: topic, NumPartitions: 1, ReplicationFactor: 3}}
		var resp kmsg.CreateTopicsResponse
		c.call(int(controller-1), 5, req, &resp)
		return len(resp.Topics) == 1 && (resp.Topics[0].ErrorCode == 0 || resp.Topics[0].ErrorCode == 36)
	})
	produce := func(first, count int) {
		t.Helper()
		for i := first; i < first+count; i++ {
			c.waitFor(fmt.Sprintf("record %d to be acknowledged", i), func() bool {
				_, leader = c.metadata(topic)
				if leader < 1 || c.nodes[leader-1] == nil {
					return false
				}
				b := record.Build(time.Now().UnixMilli(), false, []record.SimpleRecord{{Key: []byte(fmt.Sprintf("k-%d", i)), Value: []byte("v")}})
				record.SetProducer(b, 7, 0, int32(i)) // idempotent: a retry after a lost answer is not stored twice
				var resp kmsg.ProduceResponse
				c.call(int(leader-1), 9, produceTo(topic, b), &resp)
				return resp.Responses[0].PartitionResponses[0].ErrorCode == 0
			})
		}
	}
	produce(0, 20)
	old := leader
	c.stop(int(old - 1))
	c.waitFor("a new leader", func() bool { _, leader = c.metadata(topic); return leader >= 1 && leader != old })
	produce(20, 20)
	// Read everything back from the new leader.
	var keys []string
	c.waitFor("all 40 records to be readable", func() bool {
		_, leader = c.metadata(topic)
		if leader < 1 || c.nodes[leader-1] == nil {
			return false
		}
		keys = keys[:0]
		var resp kmsg.FetchResponse
		c.call(int(leader-1), 11, fetch(topic, 0, 100), &resp)
		pd := resp.Responses[0].Partitions[0]
		if pd.ErrorCode != 0 {
			return false
		}
		for rest := pd.Records; len(rest) > 0; {
			h, err := record.ParseHeader(rest)
			if err != nil {
				t.Fatal(err)
			}
			record.EachRecord(rest[:h.Size()], func(r record.Record) bool {
				if h.BaseOffset+int64(r.OffsetDelta) != int64(len(keys)) {
					t.Fatalf("offset %d follows %d records", h.BaseOffset+int64(r.OffsetDelta), len(keys))
				}
				keys = append(keys, string(r.Key))
				return true
			})
			rest = rest[h.Size():]
		}
		return len(keys) >= 40
	})
	for i, k := range keys {
		if k != fmt.Sprintf("k-%d", i) {
			t.Fatalf("offset %d holds %s", i, k)
		}
	}
	if len(keys) != 40 {
		t.Fatalf("%d records in the log, want 40", len(keys))
	}
	// The stopped node comes back and the cluster keeps working with all three.
	c.start(int(old - 1))
	produce(40, 5)
}

func produceTo(topic string, b []byte) *kmsg.ProduceRequest {
	return &kmsg.ProduceRequest{Acks: -1, TimeoutMs: 3000, TopicData: []kmsg.ProduceRequestTopicProduceData{{
		Name: topic, PartitionData: []kmsg.ProduceRequestPartitionProduceData{{Index: 0, Records: b}}}}}
}

// testLogger discards the servers' logs unless HEARTWOOD_TEST_LOG is set.
func testLogger() *slog.Logger {
	if os.Getenv("HEARTWOOD_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
