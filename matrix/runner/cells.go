package main

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// sizes are the workload sizes of a run. The small set exists for capture runs,
// where the recorded frames are committed to the repository and must stay small.
type sizes struct {
	produce, seed, after, fromOffset, tsIndex, producePad int
}

var (
	fullSizes  = sizes{produce: 500, seed: 300, after: 50, fromOffset: 123, tsIndex: 100, producePad: 180}
	smallSizes = sizes{produce: 20, seed: 30, after: 5, fromOffset: 12, tsIndex: 10, producePad: 120}
)

const fetchPad = 20

// seedT0 is the timestamp of the first seeded record; record i gets seedT0 + i
// seconds. It is an hour before the run started: recent enough that no retention
// policy would consider the records old, old enough that no client-assigned
// timestamp in the same topic could be confused with one.
var seedT0 = time.Now().Add(-time.Hour).Truncate(time.Second).UnixMilli()

// cell is everything one test needs.
type cell struct {
	ctx      context.Context
	b        *broker
	ref      ref
	cl       client
	clientID string
	op       string
	runID    string
	sz       sizes
	// noIdempotence turns the producer's idempotence off in the idempotent-produce
	// cell. It is the negative control of that cell's checker: with the same
	// faults and no idempotence the log must end up with duplicates.
	noIdempotence bool
}

func (c *cell) topic() string { return fmt.Sprintf("hw-%s-%s-%s", c.clientID, c.op, c.runID) }

func (c *cell) args(topic string) cellArgs { return cellArgs{Bootstrap: c.b.bootstrap, Topic: topic} }

var codecIDs = map[string]uint8{"": 0, "gzip": 1, "snappy": 2, "lz4": 3, "zstd": 4}

// runCell dispatches on the operation id from matrix.json.
func runCell(c *cell) error {
	switch {
	case c.op == "topic-create":
		return cellTopicCreate(c)
	case c.op == "topic-describe":
		return cellTopicDescribe(c)
	case c.op == "topic-delete":
		return cellTopicDelete(c)
	case c.op == "produce-acks-0":
		return cellProduce(c, 0, "")
	case c.op == "produce-acks-1":
		return cellProduce(c, 1, "")
	case c.op == "produce-acks-all":
		return cellProduce(c, -1, "")
	case strings.HasPrefix(c.op, "produce-") && codecIDs[strings.TrimPrefix(c.op, "produce-")] != 0:
		return cellProduce(c, -1, strings.TrimPrefix(c.op, "produce-"))
	case c.op == "fetch-earliest":
		return cellFetch(c, "earliest")
	case c.op == "fetch-latest":
		return cellFetch(c, "latest")
	case c.op == "fetch-offset":
		return cellFetch(c, "offset")
	case c.op == "offset-for-timestamp":
		return cellOffsetForTimestamp(c)
	case c.op == "group-rebalance":
		return cellGroupRebalance(c)
	case c.op == "commit-resume":
		return cellCommitResume(c)
	case c.op == "idempotent-produce":
		return cellIdempotentProduce(c)
	}
	return fmt.Errorf("operation %s has no test yet", c.op)
}

func (c *cell) createViaRef(topic string, partitions int) error {
	if err := c.ref.createTopic(c.ctx, topic, int32(partitions)); err != nil {
		return fmt.Errorf("harness could not create topic: %w", err)
	}
	return nil
}

func cellTopicCreate(c *cell) error {
	topic := c.topic()
	a := c.args(topic)
	a.Partitions = 3
	res, err := c.cl.run(c.ctx, "create-topic", a)
	if err != nil {
		return err
	}
	if !strings.Contains(res.SecondError, "TOPIC_ALREADY_EXISTS") {
		return fmt.Errorf("second create: want TOPIC_ALREADY_EXISTS, client reported %q", res.SecondError)
	}
	n, err := c.ref.partitions(c.ctx, topic)
	if err != nil {
		return err
	}
	if n != 3 {
		return fmt.Errorf("independent reader sees %d partitions, want 3", n)
	}
	return nil
}

func cellTopicDescribe(c *cell) error {
	topic := c.topic()
	if err := c.createViaRef(topic, 3); err != nil {
		return err
	}
	res, err := c.cl.run(c.ctx, "describe-topic", c.args(topic))
	if err != nil {
		return err
	}
	if len(res.Partitions) != 3 {
		return fmt.Errorf("client described %d partitions, want 3: %+v", len(res.Partitions), res.Partitions)
	}
	sort.Slice(res.Partitions, func(i, j int) bool { return res.Partitions[i].Partition < res.Partitions[j].Partition })
	for i, p := range res.Partitions {
		if p.Partition != i || p.Leader != int(c.b.nodeID) {
			return fmt.Errorf("partition %d: got id %d leader %d, want leader %d", i, p.Partition, p.Leader, c.b.nodeID)
		}
	}
	return nil
}

func cellTopicDelete(c *cell) error {
	topic := c.topic()
	if err := c.createViaRef(topic, 3); err != nil {
		return err
	}
	if _, err := c.cl.run(c.ctx, "delete-topic", c.args(topic)); err != nil {
		return err
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		n, err := c.ref.partitions(c.ctx, topic)
		if err == nil && n == -1 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("topic still visible after delete (partitions=%d, err=%v)", n, err)
		}
		time.Sleep(300 * time.Millisecond)
	}
}

func cellProduce(c *cell, acks int, codec string) error {
	topic := c.topic()
	if err := c.createViaRef(topic, 3); err != nil {
		return err
	}
	a := c.args(topic)
	a.Acks, a.Codec, a.Count, a.Pad = acks, codec, c.sz.produce, c.sz.producePad
	res, err := c.cl.run(c.ctx, "produce", a)
	if err != nil {
		return err
	}
	if acks != 0 && res.Acked != a.Count {
		return fmt.Errorf("client reports %d of %d acknowledged", res.Acked, a.Count)
	}
	recs, err := c.ref.readAll(c.ctx, topic, a.Count, 30*time.Second)
	if err != nil {
		return err
	}
	want := map[string]string{}
	for i := 0; i < a.Count; i++ {
		want[recordKey(i)] = recordValue(topic, i, a.Pad)
	}
	next := map[int32]int64{}
	for _, r := range recs {
		v, ok := want[r.Key]
		if !ok {
			return fmt.Errorf("log holds an unexpected or duplicated record with key %q at %d/%d", r.Key, r.Partition, r.Offset)
		}
		if v != r.Value {
			return fmt.Errorf("record %q has the wrong value", r.Key)
		}
		delete(want, r.Key)
		if r.Offset != next[r.Partition] {
			return fmt.Errorf("partition %d: offset %d where %d was expected (gap or reordering)", r.Partition, r.Offset, next[r.Partition])
		}
		next[r.Partition]++
		if r.Codec != codecIDs[codec] {
			return fmt.Errorf("record %q is stored in a batch with codec %d, want %d (%q)", r.Key, r.Codec, codecIDs[codec], codec)
		}
	}
	if len(want) != 0 {
		return fmt.Errorf("%d of %d produced records are missing from the log", len(want), a.Count)
	}
	return nil
}

func cellFetch(c *cell, mode string) error {
	topic := c.topic()
	if err := c.createViaRef(topic, 1); err != nil {
		return err
	}
	if err := c.ref.seed(c.ctx, topic, 0, c.sz.seed, fetchPad, seedT0); err != nil {
		return fmt.Errorf("harness could not seed: %w", err)
	}
	a := c.args(topic)
	a.Pad, a.Acks = fetchPad, -1
	a.Group = "g-" + topic // only clients with no group-less consumer (KafkaJS) use it
	firstOffset := 0
	switch mode {
	case "earliest":
		a.Start, a.Count = "earliest", c.sz.seed
	case "latest":
		a.Start, a.Count, a.First, a.ProduceAfter = "latest", c.sz.after, c.sz.seed, c.sz.after
		firstOffset = c.sz.seed
	case "offset":
		a.Start, a.Count = strconv.Itoa(c.sz.fromOffset), c.sz.seed-c.sz.fromOffset
		firstOffset = c.sz.fromOffset
	}
	res, err := c.cl.run(c.ctx, "fetch", a)
	if err != nil {
		return err
	}
	if len(res.Records) != a.Count {
		return fmt.Errorf("client returned %d records, want %d", len(res.Records), a.Count)
	}
	seen := map[string]bool{}
	for i, r := range res.Records {
		if r.O != int64(firstOffset+i) {
			return fmt.Errorf("record %d has offset %d, want %d", i, r.O, firstOffset+i)
		}
		if mode == "latest" {
			// The 50 new records were produced by the client under test; their order
			// across batches is the client's business, their identity is not.
			idx, perr := strconv.Atoi(strings.TrimPrefix(r.K, "k-"))
			if perr != nil || idx < firstOffset || idx >= firstOffset+a.Count || seen[r.K] || r.V != recordValue(topic, idx, fetchPad) {
				return fmt.Errorf("offset %d holds unexpected record %q", r.O, r.K)
			}
			seen[r.K] = true
			continue
		}
		if r.K != recordKey(firstOffset+i) || r.V != recordValue(topic, firstOffset+i, fetchPad) {
			return fmt.Errorf("offset %d holds key %q, want %q", r.O, r.K, recordKey(firstOffset+i))
		}
	}
	return nil
}

func cellOffsetForTimestamp(c *cell) error {
	topic := c.topic()
	if err := c.createViaRef(topic, 1); err != nil {
		return err
	}
	if err := c.ref.seed(c.ctx, topic, 0, c.sz.seed, fetchPad, seedT0); err != nil {
		return fmt.Errorf("harness could not seed: %w", err)
	}
	a := c.args(topic)
	exact := seedT0 + int64(c.sz.tsIndex)*1000
	a.Timestamps = []int64{exact, exact + 500}
	res, err := c.cl.run(c.ctx, "offset-for-timestamp", a)
	if err != nil {
		return err
	}
	want := []int64{int64(c.sz.tsIndex), int64(c.sz.tsIndex) + 1}
	if len(res.Offsets) != 2 || res.Offsets[0] != want[0] || res.Offsets[1] != want[1] {
		return fmt.Errorf("client got offsets %v for timestamps %v, want %v", res.Offsets, a.Timestamps, want)
	}
	return nil
}
