package main

import (
	"context"
	"fmt"
	mrand "math/rand/v2"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// The real-process chaos test of gate G3: three Heartwood processes on this
// machine, a franz-go producer with acks=all (idempotent, as franz-go is by
// default) and a franz-go consumer group, while the harness hard-kills and
// restarts brokers. Afterwards every acknowledged record must be in the log
// exactly once, and the group must have consumed every one of them.

const chaosPartitions = 3

func chaosTest(ctx context.Context, c *cluster, kills int, runID string) map[string]any {
	res := map[string]any{"status": "fail",
		"what": "three Heartwood processes; franz-go producing with acks=all (idempotent) and consuming in a group; brokers hard-killed and restarted one at a time"}
	fail := func(format string, args ...any) map[string]any {
		res["detail"] = fmt.Sprintf(format, args...)
		return res
	}
	topic := "hw-chaos-" + runID
	if err := c.createTopic(ctx, topic, chaosPartitions); err != nil {
		return fail("create topic: %v", err)
	}
	producer, err := c.client(kgo.ClientID("hw-chaos-producer"), kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.RecordDeliveryTimeout(60*time.Second), kgo.ProduceRequestTimeout(5*time.Second))
	if err != nil {
		return fail("producer: %v", err)
	}
	defer producer.Close()
	consumer, err := c.client(kgo.ClientID("hw-chaos-consumer"), kgo.ConsumerGroup("g-"+topic), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.SessionTimeout(10*time.Second), kgo.HeartbeatInterval(time.Second))
	if err != nil {
		return fail("consumer: %v", err)
	}
	defer consumer.Close()

	var mu sync.Mutex
	acked := map[int]bool{}    // record number -> acknowledged
	failed := 0                // sends the client gave up on: outcome unknown
	consumed := map[int]bool{} // record numbers the group has seen
	stop := make(chan struct{})
	var wg sync.WaitGroup
	sent := 0 // guarded by mu
	wg.Add(2)
	go func() {
		// The producer: a steady stream, each record acknowledged on its own.
		defer wg.Done()
		var inflight sync.WaitGroup
		for i := 0; ; i++ {
			select {
			case <-stop:
				inflight.Wait()
				return
			default:
			}
			i := i
			mu.Lock()
			sent = i + 1
			mu.Unlock()
			inflight.Add(1)
			producer.Produce(ctx, &kgo.Record{Topic: topic, Partition: int32(i % chaosPartitions), Key: []byte(recordKey(i)),
				Value: []byte(recordValue(topic, i, 64))}, func(_ *kgo.Record, err error) {
				mu.Lock()
				if err == nil {
					acked[i] = true
				} else {
					failed++
				}
				mu.Unlock()
				inflight.Done()
			})
			time.Sleep(2 * time.Millisecond)
		}
	}()
	consumerStop := make(chan struct{})
	go func() {
		defer wg.Done()
		for {
			select {
			case <-consumerStop:
				return
			default:
			}
			pctx, cancel := context.WithTimeout(ctx, time.Second)
			fs := consumer.PollFetches(pctx)
			cancel()
			fs.EachRecord(func(r *kgo.Record) {
				var n int
				if _, err := fmt.Sscanf(string(r.Key), "k-%d", &n); err == nil {
					mu.Lock()
					consumed[n] = true
					mu.Unlock()
				}
			})
		}
	}()

	// The chaos: one broker at a time is killed without warning, stays down a
	// moment, and is restarted on its own data directory.
	rnd := mrand.New(mrand.NewPCG(uint64(time.Now().UnixNano()), 7))
	killed := 0
	var killErr error
	for killed < kills && ctx.Err() == nil {
		time.Sleep(time.Duration(1500+rnd.IntN(1500)) * time.Millisecond)
		n := c.nodes[rnd.IntN(len(c.nodes))]
		n.kill()
		killed++
		time.Sleep(time.Duration(500+rnd.IntN(1500)) * time.Millisecond)
		if err := c.restart(ctx, n); err != nil {
			killErr = fmt.Errorf("restarting node %d after kill %d: %w", n.id, killed, err)
			break
		}
	}
	time.Sleep(2 * time.Second)
	close(stop)
	// Let the group catch up with everything acknowledged.
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		missing := 0
		for i := range acked {
			if !consumed[i] {
				missing++
			}
		}
		done := sent > 0 && missing == 0 && len(acked)+failed >= sent
		mu.Unlock()
		if done {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	close(consumerStop)
	wg.Wait()
	if killErr != nil {
		return fail("%v", killErr)
	}

	// The verdict comes from an independent read of every partition.
	inLog := map[int]int{}
	total := 0
	for p := int32(0); p < chaosPartitions; p++ {
		keys, err := readPartition(ctx, c, topic, p)
		if err != nil {
			return fail("independent read of partition %d: %v", p, err)
		}
		for _, k := range keys {
			var n int
			if _, err := fmt.Sscanf(k, "k-%d", &n); err != nil {
				return fail("partition %d holds a record nobody sent: %q", p, k)
			}
			inLog[n]++
			total++
		}
	}
	lost, duplicates, notConsumed := 0, 0, 0
	for i := range acked {
		if inLog[i] == 0 {
			lost++
		}
		if !consumed[i] {
			notConsumed++
		}
	}
	for _, n := range inLog {
		if n > 1 {
			duplicates += n - 1
		}
	}
	res["kills"], res["records_sent"], res["records_acknowledged"], res["sends_with_unknown_outcome"] = killed, sent, len(acked), failed
	res["records_in_log"], res["acknowledged_records_lost"], res["duplicates"] = total, lost, duplicates
	res["acknowledged_records_not_consumed_by_the_group"] = notConsumed
	switch {
	case lost > 0:
		return fail("%d acknowledged records are not in the log", lost)
	case duplicates > 0:
		return fail("%d duplicates in the log with idempotence on", duplicates)
	case notConsumed > 0:
		return fail("the consumer group missed %d acknowledged records", notConsumed)
	case len(acked) < 100*killed:
		return fail("only %d records were acknowledged across %d kills: the cluster was barely available", len(acked), killed)
	}
	res["status"] = "pass"
	return res
}

// readPartition reads one partition from the start to its end offset and returns
// the record keys in offset order.
func readPartition(ctx context.Context, c *cluster, topic string, partition int32) ([]string, error) {
	rc, err := c.client(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {partition: kgo.NewOffset().AtStart()}}))
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	end, err := endOffset(ctx, c, topic, partition)
	if err != nil {
		return nil, err
	}
	var keys []string
	deadline := time.Now().Add(90 * time.Second)
	for int64(len(keys)) < end && time.Now().Before(deadline) {
		pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		fs := rc.PollFetches(pctx)
		cancel()
		var gap error
		fs.EachRecord(func(r *kgo.Record) {
			if r.Offset != int64(len(keys)) && gap == nil {
				gap = fmt.Errorf("offset %d follows %d records: the log has a gap", r.Offset, len(keys))
			}
			keys = append(keys, string(r.Key))
		})
		if gap != nil {
			return nil, gap
		}
	}
	if int64(len(keys)) != end {
		return nil, fmt.Errorf("got %d of %d records", len(keys), end)
	}
	return keys, nil
}
