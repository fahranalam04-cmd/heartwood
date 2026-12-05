package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestAcks0RightAfterCreate is the experiment behind BUILD_NOTES 23. It needs real
// Kafka (HEARTWOOD_DATA with the pinned distribution) and is skipped otherwise:
//
//	HEARTWOOD_ACKS0_EXPERIMENT=1 go test ./runner -run TestAcks0RightAfterCreate -v
//
// For each of a number of new topics it produces with acks=0 the moment CreateTopics
// has returned, once without waiting and once after waitWritable, and counts the
// topics that lost records. It also counts how often Kafka's own log says it closed
// a connection because an acks=0 produce failed.
func TestAcks0RightAfterCreate(t *testing.T) {
	if os.Getenv("HEARTWOOD_ACKS0_EXPERIMENT") == "" {
		t.Skip("set HEARTWOOD_ACKS0_EXPERIMENT=1 (needs real Kafka)")
	}
	data := os.Getenv("HEARTWOOD_DATA")
	runDir := filepath.Join(data, "runs", fmt.Sprintf("acks0-%d", time.Now().UnixNano()))
	if slow := os.Getenv("HEARTWOOD_ACKS0_SLOW_DISK"); slow != "" {
		// Kafka's data on a disk where creating a partition takes long (a slow
		// fsync), which is what widens the window on a CI runner.
		runDir = filepath.Join(slow, fmt.Sprintf("hw-acks0-%d", time.Now().UnixNano()))
	}
	os.MkdirAll(runDir, 0o755)
	ctx := context.Background()
	b, err := startKafka(ctx, data, runDir, newRecorder())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		b.stop()
		os.RemoveAll(runDir)
	}()
	r := ref{addr: b.refAddr}
	if err := r.ready(ctx); err != nil {
		t.Fatal(err)
	}
	topics, records := 60, 50
	if n := os.Getenv("HEARTWOOD_ACKS0_TOPICS"); n != "" {
		fmt.Sscan(n, &topics)
	}
	for _, wait := range []bool{false, true} {
		lost, lostRecords := 0, 0
		for i := 0; i < topics; i++ {
			topic := fmt.Sprintf("acks0-%v-%d", wait, i)
			cl, err := kgo.NewClient(kgo.SeedBrokers(b.refAddr), kgo.RequiredAcks(kgo.NoAck()), kgo.DisableIdempotentWrite(),
				kgo.ProducerBatchCompression(kgo.NoCompression()), kgo.RecordPartitioner(kgo.ManualPartitioner()))
			if err != nil {
				t.Fatal(err)
			}
			adm := kadm.NewClient(cl)
			resp, err := adm.CreateTopic(ctx, 1, 1, nil, topic)
			if err != nil || resp.Err != nil {
				t.Fatalf("create: %v %v", err, resp.Err)
			}
			if wait {
				if err := waitWritable(ctx, adm, topic, 1); err != nil {
					t.Fatal(err)
				}
			}
			if os.Getenv("HEARTWOOD_ACKS0_CLIENT") == "sarama" {
				// The client of the cell that failed in CI, exactly as the cell runs it.
				drv := execClient{command: []string{filepath.Join(data, "bin", exeName("sarama-driver"))}}
				if _, err := drv.run(ctx, "produce", cellArgs{Bootstrap: b.refAddr, Topic: topic, Acks: 0, Count: records}); err != nil {
					t.Fatalf("sarama driver: %v", err)
				}
			} else {
				for k := 0; k < records; k++ {
					cl.Produce(ctx, &kgo.Record{Topic: topic, Partition: 0, Key: []byte(recordKey(k)), Value: []byte("v")}, nil)
				}
				cl.Flush(ctx)
			}
			cl.Close()
			// Give Kafka ample time, then count what arrived.
			check, _ := kgo.NewClient(kgo.SeedBrokers(b.refAddr))
			cadm := kadm.NewClient(check)
			if err := waitWritable(ctx, cadm, topic, 1); err != nil {
				t.Fatal(err)
			}
			time.Sleep(300 * time.Millisecond)
			offs, err := cadm.ListEndOffsets(ctx, topic)
			check.Close()
			if err != nil {
				t.Fatal(err)
			}
			o, _ := offs.Lookup(topic, 0)
			if o.Offset != int64(records) {
				lost++
				lostRecords += records - int(o.Offset)
			}
		}
		t.Logf("waited for the topic to be writable: %-5v  topics that lost records: %d of %d  (records lost: %d of %d)", wait, lost, topics, lostRecords, topics*records)
		if wait && lost > 0 {
			t.Errorf("records were lost even after waiting for the topic to be writable")
		}
	}
	logs, _ := filepath.Glob(filepath.Join(runDir, "kafka-logs", "*.log"))
	closes := 0
	example := ""
	for _, f := range logs {
		raw, _ := os.ReadFile(f)
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.Contains(line, "ack=0") || strings.Contains(line, "acks=0") || strings.Contains(line, "with Ack=0") {
				closes++
				if example == "" {
					example = strings.TrimSpace(line)
				}
			}
		}
	}
	t.Logf("lines in Kafka's own logs about a failed acks=0 produce: %d; first: %.300s", closes, example)
}
