// Matrix driver for Sarama. Usage: sarama-driver <op> '<json args>'.
// Prints "RESULT <json>"; the runner makes the assertions.
//
// Sarama speaks whatever protocol level Config.Version names. The default
// (sarama.DefaultVersion) is old, so it exercises the low end of the broker's
// version ranges; SARAMA_VERSION=max switches to sarama.MaxVersion.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/IBM/sarama"
)

type args struct {
	Bootstrap    string  `json:"bootstrap"`
	PaceMs       int     `json:"pace_ms"`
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
	Group        string  `json:"group"`
	Idempotent   bool    `json:"idempotent"`
	Upto         int64   `json:"upto"`
}

type rec struct {
	O int64  `json:"o"`
	K string `json:"k"`
	V string `json:"v"`
}

func config() *sarama.Config {
	cfg := sarama.NewConfig()
	cfg.ClientID = "hw-sarama"
	if os.Getenv("SARAMA_VERSION") == "max" {
		cfg.Version = sarama.MaxVersion
	}
	cfg.Producer.Return.Successes = true
	cfg.Producer.Partitioner = sarama.NewHashPartitioner
	cfg.Admin.Timeout = 15 * time.Second
	return cfg
}

func main() {
	if len(os.Args) != 3 {
		fail(errors.New("usage: sarama-driver <op> <json>"))
	}
	var a args
	fail(json.Unmarshal([]byte(os.Args[2]), &a))
	brokers := strings.Split(a.Bootstrap, ",")
	switch os.Args[1] {
	case "create-topic":
		adm := must(sarama.NewClusterAdmin(brokers, config()))
		defer adm.Close()
		detail := &sarama.TopicDetail{NumPartitions: a.Partitions, ReplicationFactor: 1}
		fail(adm.CreateTopic(a.Topic, detail, false))
		second := ""
		if err := adm.CreateTopic(a.Topic, detail, false); err != nil {
			second = errName(err)
		}
		result(map[string]any{"second_error": second})
	case "describe-topic":
		adm := must(sarama.NewClusterAdmin(brokers, config()))
		defer adm.Close()
		md := must(adm.DescribeTopics([]string{a.Topic}))
		if len(md) != 1 || md[0].Err != sarama.ErrNoError {
			fail(fmt.Errorf("describe: %+v", md))
		}
		var parts []map[string]any
		for _, p := range md[0].Partitions {
			parts = append(parts, map[string]any{"partition": p.ID, "leader": p.Leader})
		}
		result(map[string]any{"partitions": parts})
	case "delete-topic":
		adm := must(sarama.NewClusterAdmin(brokers, config()))
		defer adm.Close()
		fail(adm.DeleteTopic(a.Topic))
		result(map[string]any{})
	case "produce":
		result(map[string]any{"acked": produce(brokers, a, a.First, a.Count)})
	case "failover-produce":
		// One record at a time with Sarama's idempotent producer while the harness
		// kills the partition's leader. A record Sarama gives up on is sent again by
		// the application, and reported as such.
		cfg := config()
		cfg.Producer.Idempotent = true
		cfg.Producer.RequiredAcks = sarama.WaitForAll
		cfg.Producer.Retry.Max = 20
		cfg.Producer.Retry.Backoff = 250 * time.Millisecond
		cfg.Net.MaxOpenRequests = 1
		p := must(sarama.NewSyncProducer(brokers, cfg))
		acked, resent := []int{}, []int{}
		deadline := time.Now().Add(90 * time.Second)
		for i := 0; i < a.Count; i++ {
			for {
				_, _, err := p.SendMessage(&sarama.ProducerMessage{Topic: a.Topic,
					Key: sarama.StringEncoder(fmt.Sprintf("k-%d", i)), Value: sarama.StringEncoder(fmt.Sprintf("%s-%d-", a.Topic, i))})
				if err == nil {
					break
				}
				if time.Now().After(deadline) {
					fail(err)
				}
				resent = append(resent, i)
				time.Sleep(200 * time.Millisecond)
			}
			acked = append(acked, i)
			time.Sleep(time.Duration(a.PaceMs) * time.Millisecond)
		}
		p.Close()
		result(map[string]any{"acked_ids": acked, "resent": resent})
	case "fetch":
		c := must(sarama.NewConsumer(brokers, config()))
		defer c.Close()
		var off int64
		switch a.Start {
		case "earliest":
			off = sarama.OffsetOldest
		case "latest":
			off = sarama.OffsetNewest
		default:
			off = must(strconv.ParseInt(a.Start, 10, 64))
		}
		pc := must(c.ConsumePartition(a.Topic, 0, off))
		defer pc.Close()
		var got []rec
		collect := func(d time.Duration) {
			timer := time.After(d)
			for {
				select {
				case m := <-pc.Messages():
					got = append(got, rec{m.Offset, string(m.Key), string(m.Value)})
					if len(got) >= a.Count {
						return
					}
				case err := <-pc.Errors():
					fail(err)
				case <-timer:
					return
				}
			}
		}
		if a.ProduceAfter > 0 {
			collect(3 * time.Second)
			if len(got) != 0 {
				fail(fmt.Errorf("read %d records before any were produced", len(got)))
			}
			produce(brokers, a, a.First, a.ProduceAfter)
		}
		collect(30 * time.Second)
		result(map[string]any{"records": got})
	case "offset-for-timestamp":
		cl := must(sarama.NewClient(brokers, config()))
		defer cl.Close()
		var offs []int64
		for _, ts := range a.Timestamps {
			offs = append(offs, must(cl.GetOffset(a.Topic, 0, ts)))
		}
		result(map[string]any{"offsets": offs})
	case "group-rebalance":
		groupRebalance(brokers, a)
	case "commit-part":
		// Read at least Upto records of partition 0, then commit exactly Upto.
		cfg := groupConfig()
		g := must(sarama.NewConsumerGroup(brokers, a.Group, cfg))
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		seen := int64(0)
		h := &handler{each: func(s sarama.ConsumerGroupSession, m *sarama.ConsumerMessage) {
			if seen++; seen == a.Upto {
				s.MarkOffset(a.Topic, 0, a.Upto, "")
				s.Commit()
				cancel()
			}
		}}
		for ctx.Err() == nil {
			if err := g.Consume(ctx, []string{a.Topic}, h); err != nil && ctx.Err() == nil {
				fail(err)
			}
		}
		if seen < a.Upto {
			fail(fmt.Errorf("read only %d records", seen))
		}
		fail(g.Close())
		result(map[string]any{"committed": a.Upto})
	case "resume":
		g := must(sarama.NewConsumerGroup(brokers, a.Group, groupConfig()))
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		var got []rec
		h := &handler{each: func(_ sarama.ConsumerGroupSession, m *sarama.ConsumerMessage) {
			if len(got) < a.Count {
				got = append(got, rec{m.Offset, string(m.Key), string(m.Value)})
			}
			if len(got) == a.Count {
				cancel()
			}
		}}
		for ctx.Err() == nil {
			if err := g.Consume(ctx, []string{a.Topic}, h); err != nil && ctx.Err() == nil {
				fail(err)
			}
		}
		g.Close()
		result(map[string]any{"records": got})
	default:
		fail(fmt.Errorf("unknown op %q", os.Args[1]))
	}
}

func groupConfig() *sarama.Config {
	cfg := config()
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	cfg.Consumer.Offsets.AutoCommit.Enable = false
	cfg.Consumer.Group.Session.Timeout = 10 * time.Second
	cfg.Consumer.Group.Heartbeat.Interval = time.Second
	cfg.Consumer.Group.Rebalance.Timeout = 20 * time.Second
	return cfg
}

// handler adapts a function to sarama's ConsumerGroupHandler. Messages of all
// claims are funnelled through one mutex, so each() needs no locking of its own.
type handler struct {
	mu      sync.Mutex
	each    func(sarama.ConsumerGroupSession, *sarama.ConsumerMessage)
	setup   func(sarama.ConsumerGroupSession)
	cleanup func()
}

func (h *handler) Setup(s sarama.ConsumerGroupSession) error {
	if h.setup != nil {
		h.setup(s)
	}
	return nil
}

func (h *handler) Cleanup(sarama.ConsumerGroupSession) error {
	if h.cleanup != nil {
		h.cleanup()
	}
	return nil
}

func (h *handler) ConsumeClaim(s sarama.ConsumerGroupSession, c sarama.ConsumerGroupClaim) error {
	for {
		select {
		case m, ok := <-c.Messages():
			if !ok {
				return nil
			}
			h.mu.Lock()
			h.each(s, m)
			h.mu.Unlock()
		case <-s.Context().Done():
			return nil
		}
	}
}

// groupRebalance runs three members of one group in this process: A and B join,
// then C joins, then A leaves. After each change it waits for the assignment to
// settle and records who owns what. All the while every member consumes.
func groupRebalance(brokers []string, a args) {
	var mu sync.Mutex
	owned := map[string][]int32{}
	consumed := map[[2]int64]bool{}
	stops := map[string]context.CancelFunc{}
	groups := map[string]sarama.ConsumerGroup{}
	join := func(name string) {
		g := must(sarama.NewConsumerGroup(brokers, a.Group, groupConfig()))
		ctx, cancel := context.WithCancel(context.Background())
		stops[name], groups[name] = cancel, g
		h := &handler{
			setup: func(s sarama.ConsumerGroupSession) {
				mu.Lock()
				owned[name] = append([]int32(nil), s.Claims()[a.Topic]...)
				mu.Unlock()
			},
			cleanup: func() {
				mu.Lock()
				owned[name] = nil
				mu.Unlock()
			},
			each: func(_ sarama.ConsumerGroupSession, m *sarama.ConsumerMessage) {
				mu.Lock()
				consumed[[2]int64{int64(m.Partition), m.Offset}] = true
				mu.Unlock()
			},
		}
		go func() {
			for ctx.Err() == nil {
				if err := g.Consume(ctx, []string{a.Topic}, h); err != nil && ctx.Err() == nil {
					fail(err)
				}
			}
		}()
	}
	var phases []map[string][]int32
	settle := func(live ...string) {
		deadline := time.Now().Add(60 * time.Second)
		var stableSince time.Time
		for {
			mu.Lock()
			snap := map[string][]int32{}
			seen := map[int32]bool{}
			ok, total := true, 0
			for _, name := range live {
				snap[name] = append([]int32(nil), owned[name]...)
				sort.Slice(snap[name], func(i, j int) bool { return snap[name][i] < snap[name][j] })
				for _, p := range owned[name] {
					ok = ok && !seen[p]
					seen[p] = true
					total++
				}
				ok = ok && len(owned[name]) > 0
			}
			mu.Unlock()
			if ok && total == int(a.Partitions) {
				if stableSince.IsZero() {
					stableSince = time.Now()
				} else if time.Since(stableSince) > 1500*time.Millisecond {
					phases = append(phases, snap)
					return
				}
			} else {
				stableSince = time.Time{}
			}
			if time.Now().After(deadline) {
				fail(fmt.Errorf("assignment did not settle for members %v: %v", live, snap))
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	leave := func(name string) {
		stops[name]()
		groups[name].Close()
	}
	join("A")
	join("B")
	settle("A", "B")
	join("C")
	settle("A", "B", "C")
	leave("A")
	settle("B", "C")
	deadline := time.Now().Add(30 * time.Second)
	for {
		mu.Lock()
		n := len(consumed)
		mu.Unlock()
		if n >= a.Count || time.Now().After(deadline) {
			leave("B")
			leave("C")
			result(map[string]any{"phases": phases, "consumed": n})
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func produce(brokers []string, a args, first, count int) int {
	cfg := config()
	switch a.Acks {
	case 0:
		cfg.Producer.RequiredAcks = sarama.NoResponse
	case 1:
		cfg.Producer.RequiredAcks = sarama.WaitForLocal
	default:
		cfg.Producer.RequiredAcks = sarama.WaitForAll
	}
	switch a.Codec {
	case "gzip":
		cfg.Producer.Compression = sarama.CompressionGZIP
	case "snappy":
		cfg.Producer.Compression = sarama.CompressionSnappy
	case "lz4":
		cfg.Producer.Compression = sarama.CompressionLZ4
	case "zstd":
		cfg.Producer.Compression = sarama.CompressionZSTD
	}
	if a.Idempotent {
		// Sarama's requirements for an idempotent producer.
		cfg.Producer.Idempotent = true
		cfg.Producer.RequiredAcks = sarama.WaitForAll
		cfg.Producer.Retry.Max = 10
		cfg.Net.MaxOpenRequests = 1
		if cfg.Version.IsAtLeast(sarama.V0_11_0_0) == false {
			cfg.Version = sarama.V0_11_0_0
		}
	}
	p := must(sarama.NewSyncProducer(brokers, cfg))
	pad := strings.Repeat("x", a.Pad)
	var msgs []*sarama.ProducerMessage
	for i := first; i < first+count; i++ {
		msgs = append(msgs, &sarama.ProducerMessage{Topic: a.Topic,
			Key:   sarama.StringEncoder(fmt.Sprintf("k-%d", i)),
			Value: sarama.StringEncoder(fmt.Sprintf("%s-%d-%s", a.Topic, i, pad))})
	}
	fail(p.SendMessages(msgs))
	fail(p.Close())
	return len(msgs)
}

func errName(err error) string {
	var te *sarama.TopicError
	if errors.As(err, &te) {
		err = te.Err
	}
	var ke sarama.KError
	if errors.As(err, &ke) {
		if ke == sarama.ErrTopicAlreadyExists {
			return "TOPIC_ALREADY_EXISTS"
		}
		return fmt.Sprintf("KError(%d) %s", int16(ke), ke.Error())
	}
	return err.Error()
}

func must[T any](v T, err error) T {
	fail(err)
	return v
}

func result(m map[string]any) {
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
