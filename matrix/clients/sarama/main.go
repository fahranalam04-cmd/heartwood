// Matrix driver for Sarama. Usage: sarama-driver <op> '<json args>'.
// Prints "RESULT <json>"; the runner makes the assertions.
//
// Sarama speaks whatever protocol level Config.Version names. The default
// (sarama.DefaultVersion) is old, so it exercises the low end of the broker's
// version ranges; SARAMA_VERSION=max switches to sarama.MaxVersion.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/IBM/sarama"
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
	brokers := []string{a.Bootstrap}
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
	default:
		fail(fmt.Errorf("unknown op %q", os.Args[1]))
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
