package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// ref is the runner's own reader and writer, independent of the client under
// test. It prepares topics and data for a cell and checks what the client did.
// It is franz-go, used directly against the broker (not through the capture proxy).
type ref struct{ addr string }

type refRecord struct {
	Partition int32
	Offset    int64
	Key       string
	Value     string
	Codec     uint8 // compression bits of the batch the record was stored in
}

func (r ref) client(opts ...kgo.Opt) (*kgo.Client, error) {
	base := []kgo.Opt{kgo.SeedBrokers(r.addr), kgo.ClientID("hw-runner"),
		kgo.DisableIdempotentWrite(), kgo.ProducerBatchCompression(kgo.NoCompression())}
	return kgo.NewClient(append(base, opts...)...)
}

func (r ref) ready(ctx context.Context) error {
	deadline := time.Now().Add(60 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		cl, err := r.client()
		if err == nil {
			pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			_, last = kadm.NewClient(cl).ListTopics(pctx)
			cancel()
			cl.Close()
			if last == nil {
				return nil
			}
		} else {
			last = err
		}
		time.Sleep(300 * time.Millisecond)
	}
	return fmt.Errorf("broker at %s not ready: %v", r.addr, last)
}

func (r ref) createTopic(ctx context.Context, topic string, partitions int32) error {
	cl, err := r.client()
	if err != nil {
		return err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	resp, err := adm.CreateTopic(ctx, partitions, 1, nil, topic)
	if err != nil {
		return err
	}
	if resp.Err != nil {
		return resp.Err
	}
	return waitWritable(ctx, adm, topic, int(partitions))
}

// waitWritable returns once every partition of a topic answers an offset lookup
// without error, which is the first moment a produce to it is sure to be accepted.
//
// A successful CreateTopics does not promise that. In Kafka the creation is
// committed by the controller and reaches the broker's request handlers a moment
// later; a produce that arrives in between is refused with a retriable error, which
// every client retries, unless it was sent with acks=0: then there is no answer to
// retry on, the broker closes the connection, and everything the client sent is
// gone. The acks=0 cells lost all 500 records that way in one CI run
// (docs/BUILD_NOTES.md, entry 23). An offset lookup is answered by the same part of
// the broker that accepts a produce, so it is the condition to wait on; sleeping
// would only make the race rarer.
func waitWritable(ctx context.Context, adm *kadm.Client, topic string, partitions int) error {
	deadline := time.Now().Add(30 * time.Second)
	var last error
	for {
		tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		offs, err := adm.ListEndOffsets(tctx, topic)
		cancel()
		ready := 0
		last = err
		if err == nil {
			offs.Each(func(o kadm.ListedOffset) {
				if o.Topic == topic && o.Err == nil {
					ready++
				} else if o.Err != nil {
					last = o.Err
				}
			})
		}
		if ready == partitions {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("topic %s was created but %d of its %d partitions did not become writable in 30 s (last error: %v)", topic, partitions-ready, partitions, last)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// partitions returns the partition count of a topic, or -1 if it does not exist.
func (r ref) partitions(ctx context.Context, topic string) (int, error) {
	cl, err := r.client()
	if err != nil {
		return 0, err
	}
	defer cl.Close()
	td, err := kadm.NewClient(cl).ListTopics(ctx, topic)
	if err != nil {
		return 0, err
	}
	t, ok := td[topic]
	if !ok || errors.Is(t.Err, kerr.UnknownTopicOrPartition) {
		return -1, nil
	}
	if t.Err != nil {
		return 0, t.Err
	}
	return len(t.Partitions), nil
}

// createdVisibleWithin is how long the independent reader waits for a topic that a
// client under test has just created to show up in its metadata. It is the same for
// both targets: Heartwood is held to the bound Kafka is given.
const createdVisibleWithin = 15 * time.Second

// waitCreated is the independent reader's check that a topic a client has just
// created exists with the expected number of partitions.
//
// A successful CreateTopics does not promise that the next Metadata request sees
// the topic. Kafka 4.4.0 forwards CreateTopics to the controller (KafkaApis,
// line 190), which answers once the record is committed in the metadata log
// (QuorumController, lines 862 and 1000); the broker's own metadata cache is fed by
// a separate listener and catches up a moment later. A Metadata request in between
// is told the topic does not exist (docs/BUILD_NOTES.md, entry 27).
//
// So the reader polls while the topic is absent, up to createdVisibleWithin, and
// fails if it never appears. A topic that is visible with the wrong partition count,
// or a read that fails outright, is a failure at once: waiting cannot hide those.
func (r ref) waitCreated(ctx context.Context, topic string, want int) error {
	polls, err := pollCreated(ctx, func(ctx context.Context) (int, error) { return r.partitions(ctx, topic) },
		want, createdVisibleWithin, 100*time.Millisecond)
	if err != nil {
		return fmt.Errorf("topic %s: %w", topic, err)
	}
	if polls > 1 {
		// Not a failure, but worth seeing in the log: it is the race above, caught.
		fmt.Printf("note: topic %s appeared to the independent reader only on poll %d after CreateTopics returned\n", topic, polls)
	}
	return nil
}

// pollCreated runs probe (which returns a partition count, or -1 for a topic that
// does not exist) until the topic exists, then checks its partition count. It
// returns how many probes it took. It is separate from the broker call so that its
// negative controls can run without a broker (checkers_test.go).
func pollCreated(ctx context.Context, probe func(context.Context) (int, error), want int, limit, every time.Duration) (int, error) {
	deadline := time.Now().Add(limit)
	for polls := 1; ; polls++ {
		n, err := probe(ctx)
		switch {
		case err != nil:
			return polls, fmt.Errorf("independent reader failed: %w", err)
		case n == want:
			return polls, nil
		case n >= 0:
			return polls, fmt.Errorf("independent reader sees %d partitions, want %d", n, want)
		case !time.Now().Before(deadline):
			return polls, fmt.Errorf("independent reader still does not see the topic %v after CreateTopics returned (%d polls), want %d partitions", limit, polls, want)
		}
		select {
		case <-ctx.Done():
			return polls, fmt.Errorf("independent reader gave up waiting for the topic: %w", ctx.Err())
		case <-time.After(every):
		}
	}
}

func recordKey(i int) string { return fmt.Sprintf("k-%d", i) }

func recordValue(topic string, i, pad int) string {
	return fmt.Sprintf("%s-%d-%s", topic, i, strings.Repeat("x", pad))
}

// seed writes records first..first+count-1 to partition 0, uncompressed, with
// timestamp t0 + i seconds, one produce request per `per` records.
func (r ref) seed(ctx context.Context, topic string, first, count, pad int, t0 int64) error {
	cl, err := r.client(kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		return err
	}
	defer cl.Close()
	var recs []*kgo.Record
	for i := first; i < first+count; i++ {
		recs = append(recs, &kgo.Record{Topic: topic, Partition: 0, Key: []byte(recordKey(i)),
			Value: []byte(recordValue(topic, i, pad)), Timestamp: time.UnixMilli(t0 + int64(i)*1000)})
	}
	return cl.ProduceSync(ctx, recs...).FirstErr()
}

// seedSpread writes records 0..count-1 across all partitions (by key hash).
func (r ref) seedSpread(ctx context.Context, topic string, count, pad int) error {
	cl, err := r.client()
	if err != nil {
		return err
	}
	defer cl.Close()
	var recs []*kgo.Record
	for i := 0; i < count; i++ {
		recs = append(recs, &kgo.Record{Topic: topic, Key: []byte(recordKey(i)), Value: []byte(recordValue(topic, i, pad))})
	}
	return cl.ProduceSync(ctx, recs...).FirstErr()
}

// committed returns the offset a group has committed for partition 0 of a topic,
// or -1 if it has none.
func (r ref) committed(ctx context.Context, group, topic string) (int64, error) {
	cl, err := r.client()
	if err != nil {
		return 0, err
	}
	defer cl.Close()
	offsets, err := kadm.NewClient(cl).FetchOffsets(ctx, group)
	if err != nil {
		return 0, err
	}
	if o, ok := offsets.Lookup(topic, 0); ok {
		if o.Err != nil {
			return 0, o.Err
		}
		return o.At, nil
	}
	return -1, nil
}

// readAll reads every partition of the topic from the start. It keeps reading
// until it has `want` records and a quiet period has passed (so surplus records
// would be seen too), or until the limit.
func (r ref) readAll(ctx context.Context, topic string, want int, limit time.Duration) ([]refRecord, error) {
	n, err := r.partitions(ctx, topic)
	if err != nil {
		return nil, err
	}
	if n < 0 {
		return nil, fmt.Errorf("topic %s does not exist", topic)
	}
	offs := map[int32]kgo.Offset{}
	for p := 0; p < n; p++ {
		offs[int32(p)] = kgo.NewOffset().AtStart()
	}
	cl, err := r.client(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: offs}))
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	var out []refRecord
	deadline := time.Now().Add(limit)
	quiet := 0
	for time.Now().Before(deadline) {
		pctx, cancel := context.WithTimeout(ctx, 700*time.Millisecond)
		fs := cl.PollFetches(pctx)
		cancel()
		for _, e := range fs.Errors() {
			if !errors.Is(e.Err, context.DeadlineExceeded) && !errors.Is(e.Err, context.Canceled) {
				return nil, fmt.Errorf("reference read: %w", e.Err)
			}
		}
		before := len(out)
		fs.EachRecord(func(k *kgo.Record) {
			out = append(out, refRecord{k.Partition, k.Offset, string(k.Key), string(k.Value), k.Attrs.CompressionType()})
		})
		if len(out) == before {
			quiet++
		} else {
			quiet = 0
		}
		if len(out) >= want && quiet >= 2 {
			break
		}
	}
	return out, nil
}
