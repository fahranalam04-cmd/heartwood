// Matrix driver for franz-go. Usage: franz-driver <op> '<json args>'.
// It performs one client operation and prints "RESULT <json>". All assertions are
// made by the runner, so every client is held to the same checks.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type args struct {
	Bootstrap    string  `json:"bootstrap"`
	Topic        string  `json:"topic"`
	Partitions   int32   `json:"partitions"`
	Acks         int     `json:"acks"`
	Codec        string  `json:"codec"`
	Count        int     `json:"count"`
	First        int     `json:"first"`
	Pad          int     `json:"pad"`
	Start        string  `json:"start"`
	ProduceAfter int     `json:"produce_after"`
	Timestamps   []int64 `json:"timestamps"`
}

type rec struct {
	O int64  `json:"o"`
	K string `json:"k"`
	V string `json:"v"`
}

func main() {
	if len(os.Args) != 3 {
		fail(errors.New("usage: franz-driver <op> <json>"))
	}
	var a args
	fail(json.Unmarshal([]byte(os.Args[2]), &a))
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	base := []kgo.Opt{kgo.SeedBrokers(a.Bootstrap), kgo.ClientID("hw-franz-go")}
	switch os.Args[1] {
	case "create-topic":
		cl := must(kgo.NewClient(base...))
		defer cl.Close()
		adm := kadm.NewClient(cl)
		r, err := adm.CreateTopic(ctx, a.Partitions, 1, nil, a.Topic)
		fail(err)
		fail(r.Err)
		second := ""
		if r2, err := adm.CreateTopic(ctx, a.Partitions, 1, nil, a.Topic); err != nil {
			second = errName(err)
		} else if r2.Err != nil {
			second = errName(r2.Err)
		}
		result(map[string]any{"second_error": second})
	case "describe-topic":
		cl := must(kgo.NewClient(base...))
		defer cl.Close()
		td, err := kadm.NewClient(cl).ListTopics(ctx, a.Topic)
		fail(err)
		t, ok := td[a.Topic]
		if !ok || t.Err != nil {
			fail(fmt.Errorf("topic %s: %v", a.Topic, t.Err))
		}
		var parts []map[string]any
		for _, p := range t.Partitions.Sorted() {
			parts = append(parts, map[string]any{"partition": p.Partition, "leader": p.Leader})
		}
		result(map[string]any{"partitions": parts})
	case "delete-topic":
		cl := must(kgo.NewClient(base...))
		defer cl.Close()
		r, err := kadm.NewClient(cl).DeleteTopic(ctx, a.Topic)
		fail(err)
		fail(r.Err)
		result(map[string]any{})
	case "produce":
		result(map[string]any{"acked": produce(ctx, base, a, a.First, a.Count)})
	case "fetch":
		var off kgo.Offset
		switch a.Start {
		case "earliest":
			off = kgo.NewOffset().AtStart()
		case "latest":
			off = kgo.NewOffset().AtEnd()
		default:
			var n int64
			fmt.Sscan(a.Start, &n)
			off = kgo.NewOffset().At(n)
		}
		cl := must(kgo.NewClient(append(base, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{a.Topic: {0: off}}))...))
		defer cl.Close()
		var got []rec
		poll := func(d time.Duration) {
			pctx, pcancel := context.WithTimeout(ctx, d)
			defer pcancel()
			fs := cl.PollFetches(pctx)
			for _, e := range fs.Errors() {
				if !errors.Is(e.Err, context.DeadlineExceeded) {
					fail(e.Err)
				}
			}
			fs.EachRecord(func(r *kgo.Record) { got = append(got, rec{r.Offset, string(r.Key), string(r.Value)}) })
		}
		if a.ProduceAfter > 0 {
			// Give the client time to resolve "latest" before anything new is written.
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				poll(500 * time.Millisecond)
			}
			if len(got) != 0 {
				fail(fmt.Errorf("read %d records before any were produced", len(got)))
			}
			produce(ctx, base, a, a.First, a.ProduceAfter)
		}
		deadline := time.Now().Add(30 * time.Second)
		for len(got) < a.Count && time.Now().Before(deadline) {
			poll(time.Second)
		}
		result(map[string]any{"records": got})
	case "offset-for-timestamp":
		cl := must(kgo.NewClient(base...))
		defer cl.Close()
		adm := kadm.NewClient(cl)
		var offs []int64
		for _, ts := range a.Timestamps {
			lo, err := adm.ListOffsetsAfterMilli(ctx, ts, a.Topic)
			fail(err)
			o, ok := lo.Lookup(a.Topic, 0)
			if !ok || o.Err != nil {
				fail(fmt.Errorf("list offsets: %v", o.Err))
			}
			offs = append(offs, o.Offset)
		}
		result(map[string]any{"offsets": offs})
	default:
		fail(fmt.Errorf("unknown op %q", os.Args[1]))
	}
}

func produce(ctx context.Context, base []kgo.Opt, a args, first, count int) int {
	opts := append([]kgo.Opt{}, base...)
	opts = append(opts, kgo.DisableIdempotentWrite())
	switch a.Acks {
	case 0:
		opts = append(opts, kgo.RequiredAcks(kgo.NoAck()))
	case 1:
		opts = append(opts, kgo.RequiredAcks(kgo.LeaderAck()))
	default:
		opts = append(opts, kgo.RequiredAcks(kgo.AllISRAcks()))
	}
	switch a.Codec {
	case "gzip":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.GzipCompression()))
	case "snappy":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.SnappyCompression()))
	case "lz4":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.Lz4Compression()))
	case "zstd":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.ZstdCompression()))
	default:
		opts = append(opts, kgo.ProducerBatchCompression(kgo.NoCompression()))
	}
	cl := must(kgo.NewClient(opts...))
	defer cl.Close()
	pad := strings.Repeat("x", a.Pad)
	var recs []*kgo.Record
	for i := first; i < first+count; i++ {
		recs = append(recs, &kgo.Record{Topic: a.Topic, Key: []byte(fmt.Sprintf("k-%d", i)),
			Value: []byte(fmt.Sprintf("%s-%d-%s", a.Topic, i, pad))})
	}
	res := cl.ProduceSync(ctx, recs...)
	acked := 0
	for _, r := range res {
		fail(r.Err)
		acked++
	}
	fail(cl.Flush(ctx))
	return acked
}

func errName(err error) string {
	var ke *kerr.Error
	if errors.As(err, &ke) {
		return ke.Message
	}
	return err.Error()
}

func must[T any](v T, err error) T {
	fail(err)
	return v
}

func result(m map[string]any) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	b, _ := json.Marshal(m)
	fmt.Println("RESULT " + string(b))
	os.Exit(0)
}

func fail(err error) {
	if err != nil {
		fmt.Println("ERROR " + err.Error())
		os.Exit(1)
	}
}
