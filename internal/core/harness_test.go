package core

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/internal/storage"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// harness drives a Node the way a host does, but through the wire encoding in
// both directions, so every test also exercises ParseRequest and EncodeResponse.
type harness struct {
	t    testing.TB
	fs   *storage.MemFS
	cfg  Config
	n    *Node
	now  Time
	corr int32
	sent map[int32]sentReq // correlation id -> what was asked
}

type sentReq struct{ key, version int16 }

func newHarness(t testing.TB, mutate ...func(*Config)) *harness {
	cfg := DefaultConfig()
	cfg.Seed = 42
	cfg.Log.SegmentBytes = 4000
	cfg.Log.IndexIntervalBytes = 256
	for _, m := range mutate {
		m(&cfg)
	}
	h := &harness{t: t, fs: storage.NewMemFS(), cfg: cfg, now: Time{Mono: 1, Wall: 1_750_000_000_000}, sent: map[int32]sentReq{}}
	h.boot()
	return h
}

func (h *harness) boot() {
	h.t.Helper()
	h.n = New(h.cfg, h.fs)
	if err := h.n.Start(h.now); err != nil {
		h.t.Fatalf("start: %v", err)
	}
}

// restart shuts the node down cleanly and starts a new one on the same disk.
func (h *harness) restart() {
	h.t.Helper()
	if err := h.n.Shutdown(); err != nil {
		h.t.Fatalf("shutdown: %v", err)
	}
	h.boot()
}

// crash loses the node's memory and whatever the disk had not synced.
func (h *harness) crash(seed uint64, torn bool) {
	h.t.Helper()
	h.n.Abandon()
	h.fs.Crash(NewRand(seed), torn)
	h.boot()
}

func (h *harness) advance(ms int64) {
	h.now.Mono += ms * Millisecond
	h.now.Wall += ms
}

// frame encodes a request as a client would.
func frame(key, version int16, corr int32, body kmsg.Message) []byte {
	var w kmsg.Writer
	hdr := kmsg.RequestHeader{RequestApiKey: key, RequestApiVersion: version, CorrelationId: corr, ClientId: kmsg.Str("test")}
	hdr.Encode(&w, kmsg.RequestHeaderVersion(key, version))
	body.Encode(&w, version)
	return w.B
}

// send delivers a request on a connection without ending the batch.
func (h *harness) send(conn ConnID, version int16, body kmsg.Message) int32 {
	h.t.Helper()
	key := body.(interface{ APIKey() int16 }).APIKey()
	h.corr++
	req, err := ParseRequest(conn, frame(key, version, h.corr, body))
	if err != nil {
		h.t.Fatalf("ParseRequest(%s v%d): %v", apiName(key), version, err)
	}
	h.sent[h.corr] = sentReq{key, version}
	h.n.Handle(h.now, req)
	return h.corr
}

type reply struct {
	conn ConnID
	corr int32
	kind OutputKind
	body kmsg.Message
}

// end closes the batch of events and returns what the node emitted, decoded
// from the encoded response frames.
func (h *harness) end() []reply {
	h.t.Helper()
	h.n.EndBatch(h.now)
	return h.take()
}

func (h *harness) take() []reply {
	h.t.Helper()
	var out []reply
	for _, o := range h.n.TakeOutputs() {
		r := reply{conn: o.Conn, corr: o.CorrelationID, kind: o.Kind}
		if o.Kind == Respond {
			b := EncodeResponse(o)
			rd := kmsg.NewReader(b[4:])
			var hdr kmsg.ResponseHeader
			hdr.Decode(rd, kmsg.ResponseHeaderVersion(o.Key, o.Version))
			sent, ok := h.sent[hdr.CorrelationId]
			if !ok || sent.key != o.Key || sent.version != o.Version {
				h.t.Fatalf("response with correlation id %d does not match a request", hdr.CorrelationId)
			}
			r.body = kmsg.NewResponse(o.Key)
			r.body.Decode(rd, o.Version)
			if rd.Err() != nil || rd.Remaining() != 0 {
				h.t.Fatalf("response %s v%d does not decode: %v (%d bytes left)", apiName(o.Key), o.Version, rd.Err(), rd.Remaining())
			}
		}
		out = append(out, r)
	}
	return out
}

func (h *harness) tick() []reply {
	h.n.Handle(h.now, Tick{})
	return h.end()
}

// call sends one request on a fresh batch and returns its response.
func call[R kmsg.Message](h *harness, version int16, body kmsg.Message) R {
	h.t.Helper()
	corr := h.send(1, version, body)
	for _, r := range h.end() {
		if r.corr == corr && r.kind == Respond {
			return r.body.(R)
		}
	}
	h.t.Fatalf("no response to %T", body)
	var zero R
	return zero
}

func (h *harness) createTopic(name string, partitions int32, configs ...string) *kmsg.CreateTopicsResponseCreatableTopicResult {
	h.t.Helper()
	req := &kmsg.CreateTopicsRequest{TimeoutMs: 1000, Topics: []kmsg.CreateTopicsRequestCreatableTopic{{Name: name, NumPartitions: partitions, ReplicationFactor: 1}}}
	for i := 0; i+1 < len(configs); i += 2 {
		req.Topics[0].Configs = append(req.Topics[0].Configs, kmsg.CreateTopicsRequestCreatableTopicConfig{Name: configs[i], Value: kmsg.Str(configs[i+1])})
	}
	resp := call[*kmsg.CreateTopicsResponse](h, 7, req)
	return &resp.Topics[0]
}

func (h *harness) mustCreate(name string, partitions int32, configs ...string) [16]byte {
	h.t.Helper()
	r := h.createTopic(name, partitions, configs...)
	if r.ErrorCode != 0 {
		h.t.Fatalf("create %s: error %d %v", name, r.ErrorCode, r.ErrorMessage)
	}
	return r.TopicId
}

// testBatch builds a batch of n records with distinct, recognisable contents.
func testBatch(tag string, n int, ts int64) []byte {
	recs := make([]record.SimpleRecord, n)
	for i := range recs {
		recs[i] = record.SimpleRecord{Key: []byte(fmt.Sprintf("%s-%d", tag, i)), Value: bytes.Repeat([]byte{byte(len(tag) + i)}, 40), TimestampDelta: int64(i)}
	}
	return record.Build(ts, false, recs)
}

func produceReq(topic string, partition int32, acks int16, batch []byte) *kmsg.ProduceRequest {
	return &kmsg.ProduceRequest{Acks: acks, TimeoutMs: 5000, TopicData: []kmsg.ProduceRequestTopicProduceData{{
		Name: topic, PartitionData: []kmsg.ProduceRequestPartitionProduceData{{Index: partition, Records: batch}}}}}
}

// produce sends one batch with acks=all at version 9 (topic names) and returns the partition response.
func (h *harness) produce(topic string, partition int32, batch []byte) *kmsg.ProduceResponsePartitionProduceResponse {
	h.t.Helper()
	resp := call[*kmsg.ProduceResponse](h, 9, produceReq(topic, partition, -1, batch))
	return &resp.Responses[0].PartitionResponses[0]
}

func fetchReq(topic string, partition int32, offset int64, maxWaitMs, minBytes int32) *kmsg.FetchRequest {
	req := &kmsg.FetchRequest{}
	req.SetDefaults()
	req.MaxWaitMs, req.MinBytes, req.MaxBytes = maxWaitMs, minBytes, 1<<20
	req.SessionEpoch = -1
	p := kmsg.FetchRequestFetchPartition{}
	p.SetDefaults()
	p.Partition, p.FetchOffset, p.PartitionMaxBytes = partition, offset, 1<<20
	req.Topics = []kmsg.FetchRequestFetchTopic{{Topic: topic, Partitions: []kmsg.FetchRequestFetchPartition{p}}}
	return req
}

// fetch reads without waiting, at version 12 (topic names).
func (h *harness) fetch(topic string, partition int32, offset int64) *kmsg.FetchResponsePartitionData {
	h.t.Helper()
	resp := call[*kmsg.FetchResponse](h, 12, fetchReq(topic, partition, offset, 0, 0))
	return &resp.Responses[0].Partitions[0]
}

// readAll fetches a partition from an offset to its high watermark and returns the batches.
func (h *harness) readAll(topic string, partition int32, from int64) [][]byte {
	h.t.Helper()
	var out [][]byte
	for {
		pr := h.fetch(topic, partition, from)
		if pr.ErrorCode != 0 {
			h.t.Fatalf("fetch %s-%d at %d: error %d", topic, partition, from, pr.ErrorCode)
		}
		if len(pr.Records) == 0 {
			return out
		}
		for b := pr.Records; len(b) > 0; {
			hd, err := record.ParseHeader(b)
			if err != nil || hd.Size() > len(b) {
				h.t.Fatalf("fetch returned a partial batch: %v", err)
			}
			out = append(out, append([]byte(nil), b[:hd.Size()]...))
			from = hd.NextOffset()
			b = b[hd.Size():]
		}
	}
}
