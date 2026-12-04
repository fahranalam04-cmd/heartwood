package main

import (
	"context"
	"fmt"
	mrand "math/rand/v2"
	"os/exec"
	"runtime"
	"strings"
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

func chaosTest(ctx context.Context, c *cluster, kills, partitions int, runID string) map[string]any {
	res := map[string]any{"status": "fail",
		"what": "three Heartwood processes; franz-go producing with acks=all (idempotent) and consuming in a group; brokers hard-killed and restarted one at a time"}
	if partitions > 0 {
		res["what"] = "three Heartwood processes on separate loopback addresses; franz-go producing with acks=all (idempotent) and consuming in a group; brokers hard-killed and restarted, and cut off from each other with iptables while clients can still reach them"
		if err := partitionSetup(); err != nil {
			res["detail"] = "cannot install firewall rules: " + err.Error()
			return res
		}
		defer partitionTeardown()
	}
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
	killed, cut := 0, 0
	var killErr error
	for (killed < kills || cut < partitions) && ctx.Err() == nil && killErr == nil {
		time.Sleep(time.Duration(1500+rnd.IntN(1500)) * time.Millisecond)
		n := c.nodes[rnd.IntN(len(c.nodes))]
		// Alternate while both kinds of fault remain to be done.
		if cut < partitions && (killed >= kills || (killed+cut)%2 == 1) {
			// The node is cut off from the other two, in both directions, for longer
			// than an election takes; clients can still reach it, so if it was a
			// leader it goes on being asked.
			if err := partitionIsolate(c, n); err != nil {
				killErr = fmt.Errorf("isolating node %d: %w", n.id, err)
				break
			}
			cut++
			time.Sleep(time.Duration(2000+rnd.IntN(3000)) * time.Millisecond)
			if err := partitionHeal(); err != nil {
				killErr = fmt.Errorf("healing the partition of node %d: %w", n.id, err)
			}
			continue
		}
		n.kill()
		killed++
		time.Sleep(time.Duration(500+rnd.IntN(1500)) * time.Millisecond)
		if err := c.restart(ctx, n); err != nil {
			killErr = fmt.Errorf("restarting node %d after kill %d: %w", n.id, killed, err)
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
	res["kills"], res["partitions"], res["records_sent"], res["records_acknowledged"], res["sends_with_unknown_outcome"] = killed, cut, sent, len(acked), failed
	res["records_in_log"], res["acknowledged_records_lost"], res["duplicates"] = total, lost, duplicates
	res["acknowledged_records_not_consumed_by_the_group"] = notConsumed
	switch {
	case lost > 0:
		return fail("%d acknowledged records are not in the log", lost)
	case duplicates > 0:
		return fail("%d duplicates in the log with idempotence on", duplicates)
	case notConsumed > 0:
		return fail("the consumer group missed %d acknowledged records", notConsumed)
	case len(acked) < 100*(killed+cut):
		return fail("only %d records were acknowledged across %d kills and %d partitions: the cluster was barely available", len(acked), killed, cut)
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

// ---------------------------------------------------------------- real partitions (Linux)

// The partition variant uses iptables, through passwordless sudo as on a CI
// runner. Every rule lives in a chain of its own, so healing is one flush and
// nothing else on the machine is touched. This code cannot run on the development
// laptop (Windows); it is exercised only by the workflow_dispatch CI job.

const chaosChain = "HEARTWOOD_CHAOS"

func iptables(args ...string) error {
	full := append([]string{"-n", "iptables", "-w", "5"}, args...)
	out, err := exec.Command("sudo", full...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("sudo iptables %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

// partitionSetup creates the chain and hooks it into INPUT. On loopback every
// packet between two nodes passes INPUT exactly once, so INPUT is enough.
func partitionSetup() error {
	if runtime.GOOS != "linux" {
		return fmt.Errorf("network partitions need Linux and iptables; this is %s", runtime.GOOS)
	}
	partitionTeardown() // leftovers of an interrupted earlier run
	if err := iptables("-N", chaosChain); err != nil {
		return err
	}
	return iptables("-I", "INPUT", "1", "-j", chaosChain)
}

func partitionTeardown() {
	// Each step may legitimately fail (nothing to remove); none of the errors matter.
	iptables("-D", "INPUT", "-j", chaosChain)
	iptables("-F", chaosChain)
	iptables("-X", chaosChain)
}

// partitionIsolate drops every packet between one node's address and each other
// node's address, in both directions. Clients connect from 127.0.0.1 and are not
// affected.
func partitionIsolate(c *cluster, victim *clusterNode) error {
	for _, other := range c.nodes {
		if other == victim {
			continue
		}
		for _, pair := range [][2]string{{victim.ip, other.ip}, {other.ip, victim.ip}} {
			if err := iptables("-A", chaosChain, "-s", pair[0], "-d", pair[1], "-j", "DROP"); err != nil {
				partitionHeal()
				return err
			}
		}
	}
	return nil
}

func partitionHeal() error { return iptables("-F", chaosChain) }
