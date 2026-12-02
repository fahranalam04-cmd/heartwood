package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Milestone 2 cells: consumer groups, committed offsets across a broker restart,
// and the idempotent producer under a network fault.

const groupPartitions = 4

func standardIndex(topic string, r refRecord, pad int) (int, bool) {
	i, err := strconv.Atoi(strings.TrimPrefix(r.Key, "k-"))
	if err != nil || !strings.HasPrefix(r.Key, "k-") || r.Value != recordValue(topic, i, pad) {
		return 0, false
	}
	return i, true
}

func cellGroupRebalance(c *cell) error {
	topic := c.topic()
	if err := c.createViaRef(topic, groupPartitions); err != nil {
		return err
	}
	count := c.sz.seed
	if err := c.ref.seedSpread(c.ctx, topic, count, fetchPad); err != nil {
		return fmt.Errorf("harness could not seed: %w", err)
	}
	a := c.args(topic)
	a.Group, a.Partitions, a.Count = "g-"+topic, groupPartitions, count
	res, err := c.cl.run(c.ctx, "group-rebalance", a)
	if err != nil {
		return err
	}
	if err := checkAssignments(res.Phases, groupPartitions); err != nil {
		return err
	}
	if res.Consumed != count {
		return fmt.Errorf("the group consumed %d distinct records, %d were written", res.Consumed, count)
	}
	return nil
}

// checkAssignments judges the three settled assignments a group reported (two
// members, then three, then two again after one left): in each, every partition has
// exactly one owner and every member owns something.
func checkAssignments(phases []map[string][]int, partitions int) error {
	if len(phases) != 3 {
		return fmt.Errorf("client reported %d settled assignments, want 3 (two members, three, two)", len(phases))
	}
	for i, wantMembers := range []int{2, 3, 2} {
		phase := phases[i]
		if len(phase) != wantMembers {
			return fmt.Errorf("phase %d: %d members own partitions, want %d: %v", i+1, len(phase), wantMembers, phase)
		}
		owner := map[int]string{}
		for member, parts := range phase {
			if len(parts) == 0 {
				return fmt.Errorf("phase %d: member %s owns nothing: %v", i+1, member, phase)
			}
			for _, p := range parts {
				if other, taken := owner[p]; taken {
					return fmt.Errorf("phase %d: partition %d is owned by both %s and %s", i+1, p, other, member)
				}
				owner[p] = member
			}
		}
		for p := 0; p < partitions; p++ {
			if owner[p] == "" {
				return fmt.Errorf("phase %d: partition %d has no owner: %v", i+1, p, phase)
			}
		}
	}
	for member := range phases[2] {
		if _, was := phases[1][member]; !was {
			return fmt.Errorf("after the leave, an unknown member %s holds partitions", member)
		}
	}
	return nil
}

func cellCommitResume(c *cell) error {
	topic := c.topic()
	if err := c.createViaRef(topic, 1); err != nil {
		return err
	}
	total := c.sz.seed
	if err := c.ref.seed(c.ctx, topic, 0, total, fetchPad, seedT0); err != nil {
		return fmt.Errorf("harness could not seed: %w", err)
	}
	a := c.args(topic)
	a.Group, a.Upto, a.Pad = "g-"+topic, int64(c.sz.fromOffset), fetchPad
	res, err := c.cl.run(c.ctx, "commit-part", a)
	if err != nil {
		return err
	}
	committed := res.Committed
	if committed <= 0 || committed >= int64(total) {
		return fmt.Errorf("client committed offset %d; the test needs a commit strictly inside 1..%d", committed, total-1)
	}
	// The broker goes down hard and comes back; the commit must have survived.
	if err := c.b.restart(); err != nil {
		return fmt.Errorf("restarting the broker: %w", err)
	}
	if err := c.ref.ready(c.ctx); err != nil {
		return err
	}
	stored, err := c.ref.committed(c.ctx, a.Group, topic)
	if err != nil {
		return fmt.Errorf("independent read of the committed offset: %w", err)
	}
	if stored != committed {
		return fmt.Errorf("after the restart the broker holds committed offset %d, the client committed %d", stored, committed)
	}
	a.Count = total - int(committed)
	res, err = c.cl.run(c.ctx, "resume", a)
	if err != nil {
		return err
	}
	return checkResumed(res.Records, committed, a.Count)
}

// checkResumed judges what a consumer returned after rejoining its group: exactly
// the records from the committed offset on, none before it, none skipped.
func checkResumed(records []fetched, committed int64, count int) error {
	if len(records) != count {
		return fmt.Errorf("the resumed consumer returned %d records, want %d (from offset %d)", len(records), count, committed)
	}
	for i, r := range records {
		want := int(committed) + i
		if r.O != int64(want) || r.K != recordKey(want) {
			return fmt.Errorf("the resumed consumer's record %d is offset %d key %q; it should have resumed at the committed offset %d", i, r.O, r.K, committed)
		}
	}
	return nil
}

func cellIdempotentProduce(c *cell) error {
	topic := c.topic()
	if err := c.createViaRef(topic, 3); err != nil {
		return err
	}
	a := c.args(topic)
	a.Acks, a.Idempotent, a.Count, a.Pad = -1, !c.noIdempotence, c.sz.produce, c.sz.producePad
	// The broker will write the first batches and the client will never hear of
	// it: the proxy swallows the responses and drops the connection.
	const drops = 2
	c.b.proxy.armProduceDrops(drops)
	res, err := c.cl.run(c.ctx, "produce", a)
	dropped := c.b.proxy.disarm()
	if err != nil {
		return err
	}
	if dropped == 0 {
		return fmt.Errorf("the fault was never triggered: no produce response was dropped, so the test proved nothing")
	}
	if res.Acked != a.Count {
		return fmt.Errorf("client reports %d of %d acknowledged", res.Acked, a.Count)
	}
	recs, err := c.ref.readAll(c.ctx, topic, a.Count, 30*time.Second)
	if err != nil {
		return err
	}
	if err := exactlyOnceInOrder(recs, a.Count, dropped, func(r refRecord) (int, bool) { return standardIndex(topic, r, a.Pad) }); err != nil {
		return err
	}
	// The java-tools client also runs Kafka's VerifiableProducer, with no fault
	// (the tool does not retry): every send it reports acknowledged must be in the
	// log exactly once.
	if j, ok := c.cl.(javaTools); ok {
		vtopic := topic + "-verifiable"
		if err := c.createViaRef(vtopic, 3); err != nil {
			return err
		}
		va := c.args(vtopic)
		va.Count = a.Count
		vres, err := j.produceVerifiable(c.ctx, va)
		if err != nil {
			return err
		}
		if vres.Acked != va.Count {
			return fmt.Errorf("kafka VerifiableProducer reports %d of %d acknowledged", vres.Acked, va.Count)
		}
		vrecs, err := c.ref.readAll(c.ctx, vtopic, va.Count, 30*time.Second)
		if err != nil {
			return err
		}
		return exactlyOnceInOrder(vrecs, va.Count, 0, verifiableIndex)
	}
	return nil
}

// exactlyOnceInOrder checks that the log holds records 0..count-1 once each, with
// gap-free offsets, and in increasing record order within each partition.
func exactlyOnceInOrder(recs []refRecord, count, dropped int, index func(refRecord) (int, bool)) error {
	seen := map[int]bool{}
	last := map[int32]int{}
	nextOffset := map[int32]int64{}
	sort.SliceStable(recs, func(i, j int) bool {
		if recs[i].Partition != recs[j].Partition {
			return recs[i].Partition < recs[j].Partition
		}
		return recs[i].Offset < recs[j].Offset
	})
	for _, r := range recs {
		i, ok := index(r)
		if !ok || i < 0 || i >= count {
			return fmt.Errorf("log holds an unexpected record (key %q) at %d/%d", r.Key, r.Partition, r.Offset)
		}
		if seen[i] {
			return fmt.Errorf("record %d is in the log twice: the retry after a lost response was not deduplicated (%d responses were dropped)", i, dropped)
		}
		seen[i] = true
		if prev, has := last[r.Partition]; has && i < prev {
			return fmt.Errorf("partition %d: record %d is stored after record %d: order was not preserved across the retry", r.Partition, i, prev)
		}
		last[r.Partition] = i
		if r.Offset != nextOffset[r.Partition] {
			return fmt.Errorf("partition %d: offset %d where %d was expected", r.Partition, r.Offset, nextOffset[r.Partition])
		}
		nextOffset[r.Partition]++
	}
	if len(seen) != count {
		return fmt.Errorf("%d of %d records are missing from the log", count-len(seen), count)
	}
	return nil
}
