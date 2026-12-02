package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// restartCheck keeps one franz-go group consumer and one idempotent franz-go
// producer alive across a hard kill and restart of the broker. The matrix's
// commit-resume cell restarts the broker between two client processes; this checks
// the harder thing, that clients which are connected when the broker dies carry on
// by themselves: the consumer must end up with every record, the producer must get
// every record acknowledged, and the log must hold each record exactly once.
//
// It is the single-node rehearsal for the failover cells of milestone 3, and like
// every check it runs against real Kafka first.
func restartCheck(ctx context.Context, b *broker, r ref, runID string) map[string]any {
	res := map[string]any{"status": "fail",
		"what": "a connected franz-go group consumer and idempotent producer ride through a hard kill and restart of the broker: every record acknowledged, consumed, and in the log exactly once"}
	fail := func(format string, args ...any) map[string]any {
		res["detail"] = fmt.Sprintf(format, args...)
		return res
	}
	topic := "hw-restart-" + runID
	if err := r.createTopic(ctx, topic, 1); err != nil {
		return fail("create topic: %v", err)
	}
	const perPhase = 150
	producer, err := kgo.NewClient(kgo.SeedBrokers(b.bootstrap), kgo.ClientID("hw-restart-producer"),
		kgo.ProduceRequestTimeout(5*time.Second), kgo.RecordDeliveryTimeout(90*time.Second))
	if err != nil {
		return fail("producer: %v", err)
	}
	defer producer.Close()
	consumer, err := kgo.NewClient(kgo.SeedBrokers(b.bootstrap), kgo.ClientID("hw-restart-consumer"),
		kgo.ConsumerGroup("g-"+topic), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.SessionTimeout(30*time.Second), kgo.HeartbeatInterval(time.Second))
	if err != nil {
		return fail("consumer: %v", err)
	}
	defer consumer.Close()
	produce := func(first int) error {
		var recs []*kgo.Record
		for i := first; i < first+perPhase; i++ {
			recs = append(recs, &kgo.Record{Topic: topic, Key: []byte(recordKey(i)), Value: []byte(recordValue(topic, i, fetchPad))})
		}
		return producer.ProduceSync(ctx, recs...).FirstErr()
	}
	seen := map[int64]bool{}
	consumeUntil := func(n int, limit time.Duration) error {
		deadline := time.Now().Add(limit)
		for len(seen) < n && time.Now().Before(deadline) {
			pctx, cancel := context.WithTimeout(ctx, time.Second)
			fs := consumer.PollFetches(pctx)
			cancel()
			for _, e := range fs.Errors() {
				if !errors.Is(e.Err, context.DeadlineExceeded) && !kgo.IsRetryableBrokerErr(e.Err) {
					// Connection errors while the broker is down are expected; the
					// client retries by itself. Anything else is reported.
					if time.Until(deadline) < 0 {
						return e.Err
					}
				}
			}
			fs.EachRecord(func(rec *kgo.Record) { seen[rec.Offset] = true })
		}
		if len(seen) < n {
			return fmt.Errorf("consumed %d of %d records", len(seen), n)
		}
		return nil
	}
	if err := produce(0); err != nil {
		return fail("produce before the restart: %v", err)
	}
	if err := consumeUntil(perPhase, 45*time.Second); err != nil {
		return fail("before the restart: %v", err)
	}
	// The broker dies while both clients are connected, and comes back.
	if err := b.restart(); err != nil {
		return fail("restarting the broker: %v", err)
	}
	if err := r.ready(ctx); err != nil {
		return fail("%v", err)
	}
	if err := produce(perPhase); err != nil {
		return fail("produce after the restart: %v", err)
	}
	if err := consumeUntil(2*perPhase, 90*time.Second); err != nil {
		return fail("after the restart: %v", err)
	}
	recs, err := r.readAll(ctx, topic, 2*perPhase, 30*time.Second)
	if err != nil {
		return fail("independent read: %v", err)
	}
	if err := exactlyOnceInOrder(recs, 2*perPhase, 0, func(rr refRecord) (int, bool) { return standardIndex(topic, rr, fetchPad) }); err != nil {
		return fail("the log after the restart: %v", err)
	}
	res["status"] = "pass"
	res["records"] = 2 * perPhase
	return res
}
