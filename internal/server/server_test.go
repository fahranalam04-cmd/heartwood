package server

import (
	"encoding/binary"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

func startTest(t *testing.T, dir string) *Server {
	t.Helper()
	cc := core.DefaultConfig()
	srv, err := Start(Config{Listen: "127.0.0.1:0", DataDir: dir, Core: cc, MaxRequestBytes: 1 << 20,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

// client is a minimal Kafka client over a real socket, built on the generated codec.
type client struct {
	t    *testing.T
	nc   net.Conn
	corr int32
}

func dial(t *testing.T, srv *Server) *client {
	t.Helper()
	nc, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	return &client{t: t, nc: nc}
}

func (c *client) send(version int16, body kmsg.Message) int32 {
	c.t.Helper()
	key := body.(interface{ APIKey() int16 }).APIKey()
	c.corr++
	w := kmsg.Writer{B: make([]byte, 4)}
	hdr := kmsg.RequestHeader{RequestApiKey: key, RequestApiVersion: version, CorrelationId: c.corr, ClientId: kmsg.Str("server-test")}
	hdr.Encode(&w, kmsg.RequestHeaderVersion(key, version))
	body.Encode(&w, version)
	binary.BigEndian.PutUint32(w.B, uint32(len(w.B)-4))
	if _, err := c.nc.Write(w.B); err != nil {
		c.t.Fatal(err)
	}
	return c.corr
}

// recv reads one response frame and decodes it as the response to (key, version).
func (c *client) recv(key, version int16, into kmsg.Message) int32 {
	c.t.Helper()
	c.nc.SetReadDeadline(time.Now().Add(10 * time.Second))
	var size [4]byte
	if _, err := io.ReadFull(c.nc, size[:]); err != nil {
		c.t.Fatalf("reading a response: %v", err)
	}
	buf := make([]byte, binary.BigEndian.Uint32(size[:]))
	if _, err := io.ReadFull(c.nc, buf); err != nil {
		c.t.Fatal(err)
	}
	r := kmsg.NewReader(buf)
	var hdr kmsg.ResponseHeader
	hdr.Decode(r, kmsg.ResponseHeaderVersion(key, version))
	into.Decode(r, version)
	if r.Err() != nil || r.Remaining() != 0 {
		c.t.Fatalf("response does not decode: %v, %d bytes left", r.Err(), r.Remaining())
	}
	return hdr.CorrelationId
}

func (c *client) closed() bool {
	c.nc.SetReadDeadline(time.Now().Add(5 * time.Second))
	var b [1]byte
	_, err := c.nc.Read(b[:])
	return err == io.EOF || (err != nil && !err.(net.Error).Timeout())
}

func batch(tag string) []byte {
	return record.Build(time.Now().UnixMilli(), false, []record.SimpleRecord{{Key: []byte(tag), Value: []byte("value of " + tag)}})
}

func produce(topic string, acks int16, b []byte) *kmsg.ProduceRequest {
	return &kmsg.ProduceRequest{Acks: acks, TimeoutMs: 5000, TopicData: []kmsg.ProduceRequestTopicProduceData{{
		Name: topic, PartitionData: []kmsg.ProduceRequestPartitionProduceData{{Index: 0, Records: b}}}}}
}

func fetch(topic string, offset int64, waitMs int32) *kmsg.FetchRequest {
	req := &kmsg.FetchRequest{}
	req.SetDefaults()
	req.MaxWaitMs, req.MinBytes, req.MaxBytes, req.SessionEpoch = waitMs, 1, 1<<20, -1
	p := kmsg.FetchRequestFetchPartition{}
	p.SetDefaults()
	p.FetchOffset, p.PartitionMaxBytes = offset, 1<<20
	req.Topics = []kmsg.FetchRequestFetchTopic{{Topic: topic, Partitions: []kmsg.FetchRequestFetchPartition{p}}}
	return req
}

func TestServerEndToEnd(t *testing.T) {
	dir := t.TempDir()
	srv := startTest(t, dir)
	c := dial(t, srv)

	// A second process on the same data directory is refused.
	if _, err := Start(Config{Listen: "127.0.0.1:0", DataDir: dir, Core: core.DefaultConfig()}); err == nil {
		t.Fatal("a second server opened a data directory that is in use")
	}

	c.send(3, &kmsg.ApiVersionsRequest{ClientSoftwareName: "t", ClientSoftwareVersion: "1"})
	var av kmsg.ApiVersionsResponse
	c.recv(kmsg.KeyApiVersions, 3, &av)
	if av.ErrorCode != 0 || len(av.ApiKeys) != len(core.ServedAPIs()) {
		t.Fatalf("ApiVersions: %+v", av)
	}

	c.send(7, &kmsg.CreateTopicsRequest{TimeoutMs: 5000, Topics: []kmsg.CreateTopicsRequestCreatableTopic{{Name: "t", NumPartitions: 1, ReplicationFactor: 1}}})
	var ct kmsg.CreateTopicsResponse
	c.recv(kmsg.KeyCreateTopics, 7, &ct)
	if ct.Topics[0].ErrorCode != 0 {
		t.Fatalf("create: %+v", ct.Topics[0])
	}

	// Pipelining: four requests written back to back, including an acks=0 produce
	// that gets no response, are answered in order.
	c1 := c.send(9, produce("t", -1, batch("a")))
	c.send(9, produce("t", 0, batch("b"))) // no response
	c3 := c.send(9, produce("t", 1, batch("c")))
	c4 := c.send(12, fetch("t", 0, 0))
	var p1, p3 kmsg.ProduceResponse
	var f4 kmsg.FetchResponse
	if got := c.recv(kmsg.KeyProduce, 9, &p1); got != c1 || p1.Responses[0].PartitionResponses[0].BaseOffset != 0 {
		t.Fatalf("first pipelined response: corr %d %+v", got, p1.Responses[0].PartitionResponses[0])
	}
	if got := c.recv(kmsg.KeyProduce, 9, &p3); got != c3 || p3.Responses[0].PartitionResponses[0].BaseOffset != 2 {
		t.Fatalf("third pipelined response: corr %d %+v", got, p3.Responses[0].PartitionResponses[0])
	}
	if got := c.recv(kmsg.KeyFetch, 12, &f4); got != c4 || f4.Responses[0].Partitions[0].HighWatermark != 3 {
		t.Fatalf("fetch after pipelined produces: corr %d hw %d", got, f4.Responses[0].Partitions[0].HighWatermark)
	}

	// A long poll on one connection is completed by a produce on another.
	waiter := dial(t, srv)
	waiter.send(12, fetch("t", 3, 30_000))
	time.Sleep(150 * time.Millisecond)
	began := time.Now()
	c.send(9, produce("t", -1, batch("d")))
	var pd kmsg.ProduceResponse
	c.recv(kmsg.KeyProduce, 9, &pd)
	var fw kmsg.FetchResponse
	waiter.recv(kmsg.KeyFetch, 12, &fw)
	if len(fw.Responses[0].Partitions[0].Records) == 0 || time.Since(began) > 5*time.Second {
		t.Fatalf("long poll: %d bytes after %v", len(fw.Responses[0].Partitions[0].Records), time.Since(began))
	}

	// Things the broker refuses close the connection and nothing else.
	big := dial(t, srv)
	big.nc.Write([]byte{0x7f, 0xff, 0xff, 0xff})
	if !big.closed() {
		t.Error("an oversized frame did not close the connection")
	}
	unknown := dial(t, srv)
	unknown.send(3, &kmsg.AddPartitionsToTxnRequest{}) // transactions are not served
	if !unknown.closed() {
		t.Error("an unserved API did not close the connection")
	}
	garbage := dial(t, srv)
	garbage.nc.Write([]byte{0, 0, 0, 9, 0, 3, 0, 9, 0, 0, 0, 1, 0xff})
	if !garbage.closed() {
		t.Error("a malformed request did not close the connection")
	}

	// Restart: a clean close, then everything is still there.
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	srv = startTest(t, dir)
	defer srv.Close()
	c = dial(t, srv)
	c.send(12, fetch("t", 0, 0))
	var again kmsg.FetchResponse
	c.recv(kmsg.KeyFetch, 12, &again)
	part := again.Responses[0].Partitions[0]
	if part.ErrorCode != 0 || part.HighWatermark != 4 {
		t.Fatalf("after restart: %+v", part.ErrorCode)
	}
	n := 0
	for b := part.Records; len(b) >= record.HeaderSize; n++ {
		h, err := record.Validate(b[:mustSize(t, b)])
		if err != nil || h.BaseOffset != int64(n) {
			t.Fatalf("batch %d after restart: %+v %v", n, h, err)
		}
		b = b[h.Size():]
	}
	if n != 4 {
		t.Fatalf("%d batches after restart, want 4", n)
	}
}

func mustSize(t *testing.T, b []byte) int {
	h, err := record.ParseHeader(b)
	if err != nil || h.Size() > len(b) {
		t.Fatalf("partial batch in fetch response: %v", err)
	}
	return h.Size()
}
