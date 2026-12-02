package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// cellArgs is what a driver is told. The same structure goes to every client.
type cellArgs struct {
	Bootstrap    string  `json:"bootstrap"`
	Topic        string  `json:"topic"`
	Partitions   int     `json:"partitions,omitempty"`
	Acks         int     `json:"acks"`
	Codec        string  `json:"codec,omitempty"`
	Count        int     `json:"count,omitempty"`
	First        int     `json:"first"`
	Pad          int     `json:"pad"`
	Start        string  `json:"start,omitempty"`
	ProduceAfter int     `json:"produce_after,omitempty"`
	Timestamps   []int64 `json:"timestamps,omitempty"`
	Group        string  `json:"group,omitempty"`
	Idempotent   bool    `json:"idempotent,omitempty"`
	Upto         int64   `json:"upto,omitempty"`
	PaceMs       int     `json:"pace_ms,omitempty"`
}

type partInfo struct {
	Partition int `json:"partition"`
	Leader    int `json:"leader"`
}

type fetched struct {
	O int64  `json:"o"`
	K string `json:"k"`
	V string `json:"v"`
}

// driverResult is what a driver reports. The runner, not the driver, decides
// whether it is right.
type driverResult struct {
	SecondError string     `json:"second_error"`
	Partitions  []partInfo `json:"partitions"`
	Acked       int        `json:"acked"`
	Records     []fetched  `json:"records"`
	Offsets     []int64    `json:"offsets"`
	// Group operations.
	Phases    []map[string][]int `json:"phases"`    // per phase: member -> partitions it owns
	Consumed  int                `json:"consumed"`  // distinct (partition, offset) pairs consumed by the group
	Committed int64              `json:"committed"` // the offset the client committed
	// The failover cell: the numbers of the records the client got acknowledged, and
	// of those its application code had to send again after the library gave up.
	AckedIDs []int `json:"acked_ids"`
	Resent   []int `json:"resent"`
}

type client interface {
	run(ctx context.Context, op string, a cellArgs) (driverResult, error)
}

// execClient runs a driver program: <command...> <op> <json>.
type execClient struct {
	command []string
	env     []string
}

func (c execClient) run(ctx context.Context, op string, a cellArgs) (driverResult, error) {
	var res driverResult
	js, _ := json.Marshal(a)
	ctx, cancel := context.WithTimeout(ctx, 150*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, c.command[0], append(append([]string{}, c.command[1:]...), op, string(js))...)
	cmd.Env = append(os.Environ(), c.env...)
	out, err := cmd.CombinedOutput()
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "RESULT ") {
			if jerr := json.Unmarshal([]byte(line[7:]), &res); jerr != nil {
				return res, fmt.Errorf("bad driver result: %v", jerr)
			}
			return res, nil
		}
	}
	return res, fmt.Errorf("driver failed (%v): %s", err, tail(string(out), 600))
}

func tail(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) > n {
		s = "..." + s[len(s)-n:]
	}
	return s
}

func venvPython(data, name string) string {
	if runtime.GOOS == "windows" {
		return filepath.Join(data, "venvs", name, "Scripts", "python.exe")
	}
	return filepath.Join(data, "venvs", name, "bin", "python")
}

func buildClients(repo, data string) map[string]client {
	drivers := filepath.Join(repo, "matrix", "clients")
	return map[string]client{
		"java-tools": javaTools{data: data},
		"franz-go":   execClient{command: []string{filepath.Join(data, "bin", exeName("franz-driver"))}},
		"sarama":     execClient{command: []string{filepath.Join(data, "bin", exeName("sarama-driver"))}},
		"confluent-kafka-python": execClient{command: []string{venvPython(data, "confluent"), "-I",
			filepath.Join(drivers, "confluent", "driver.py")}},
		"kafka-python": execClient{command: []string{venvPython(data, "kafkapython"), "-I",
			filepath.Join(drivers, "kafkapython", "driver.py")}},
		"kafkajs": execClient{command: []string{"node", filepath.Join(drivers, "kafkajs", "driver.js")},
			env: []string{"NODE_PATH=" + filepath.Join(data, "node", "kafkajs", "node_modules"),
				"KAFKAJS_NO_PARTITIONER_WARNING=1"}},
	}
}

// ---------------------------------------------------------------- Kafka's own tools

// javaTools drives Apache Kafka's command-line tools: kafka-topics,
// kafka-console-producer, kafka-console-consumer and kafka-get-offsets, by their
// main classes (exactly what the bin scripts run).
type javaTools struct{ data string }

func (j javaTools) tool(ctx context.Context, stdin string, class string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	cmd := javaCmd(ctx, j.data, "256m", class, args...)
	cmd.Stdin = strings.NewReader(stdin)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	return out.String(), err
}

var partitionLine = regexp.MustCompile(`Partition:\s*(\d+)\s+Leader:\s*(-?\d+|none)`)
var offsetLine = regexp.MustCompile(`^Offset:(\d+)\t([^\t]*)\t(.*)$`)

func (j javaTools) run(ctx context.Context, op string, a cellArgs) (driverResult, error) {
	var res driverResult
	bs := []string{"--bootstrap-server", a.Bootstrap}
	switch op {
	case "create-topic":
		create := append(bs, "--create", "--topic", a.Topic, "--partitions", strconv.Itoa(a.Partitions), "--replication-factor", "1")
		out, err := j.tool(ctx, "", "org.apache.kafka.tools.TopicCommand", create...)
		if err != nil || !strings.Contains(out, "Created topic") {
			return res, fmt.Errorf("kafka-topics --create: %v: %s", err, tail(out, 400))
		}
		out, err = j.tool(ctx, "", "org.apache.kafka.tools.TopicCommand", create...)
		if err != nil && strings.Contains(out, "already exists") {
			res.SecondError = "TOPIC_ALREADY_EXISTS"
		} else {
			res.SecondError = tail(out, 200)
		}
	case "describe-topic":
		out, err := j.tool(ctx, "", "org.apache.kafka.tools.TopicCommand", append(bs, "--describe", "--topic", a.Topic)...)
		if err != nil {
			return res, fmt.Errorf("kafka-topics --describe: %v: %s", err, tail(out, 400))
		}
		for _, m := range partitionLine.FindAllStringSubmatch(out, -1) {
			p, _ := strconv.Atoi(m[1])
			l, lerr := strconv.Atoi(m[2])
			if lerr != nil {
				l = -1
			}
			res.Partitions = append(res.Partitions, partInfo{p, l})
		}
	case "failover-produce":
		// Kafka's VerifiableProducer at a steady rate. It reports every send and
		// never retries, so what it reports as acknowledged is exactly what must be
		// in the log, and sends that fail while the leader is gone are simply not
		// acknowledged.
		out, _ := j.tool(ctx, "", "org.apache.kafka.tools.VerifiableProducer", "--bootstrap-server", a.Bootstrap,
			"--topic", a.Topic, "--max-messages", strconv.Itoa(a.Count), "--acks", "-1",
			"--throughput", strconv.Itoa(1000/max(a.PaceMs, 1)), "--value-prefix", strconv.Itoa(verifiablePrefix))
		for _, line := range strings.Split(out, "\n") {
			var e vEvent
			if json.Unmarshal([]byte(strings.TrimSpace(line)), &e) == nil && e.Name == "producer_send_success" {
				if i, ok := verifiableIndex(refRecord{Value: e.Value}); ok {
					res.AckedIDs = append(res.AckedIDs, i)
				}
			}
		}
		if len(res.AckedIDs) == 0 {
			return res, fmt.Errorf("kafka VerifiableProducer reported no successful send: %s", tail(stripLog4jNoise(out), 600))
		}
	case "delete-topic":
		out, err := j.tool(ctx, "", "org.apache.kafka.tools.TopicCommand", append(bs, "--delete", "--topic", a.Topic)...)
		if err != nil {
			return res, fmt.Errorf("kafka-topics --delete: %v: %s", err, tail(out, 400))
		}
	case "group-rebalance":
		return j.groupRebalance(ctx, a)
	case "commit-part":
		return j.commitPart(ctx, a)
	case "resume":
		return j.resume(ctx, a)
	case "produce":
		if err := j.produce(ctx, a, a.First, a.Count); err != nil {
			return res, err
		}
		res.Acked = a.Count // the console producer exits 0 only after flushing without error
	case "fetch":
		args := append(bs, "--topic", a.Topic, "--partition", "0", "--offset", a.Start,
			"--max-messages", strconv.Itoa(a.Count), "--timeout-ms", "30000",
			"--formatter-property", "print.offset=true", "--formatter-property", "print.key=true")
		type outcome struct {
			out string
			err error
		}
		done := make(chan outcome, 1)
		go func() {
			out, err := j.tool(ctx, "", "org.apache.kafka.tools.consumer.ConsoleConsumer", args...)
			done <- outcome{out, err}
		}()
		if a.ProduceAfter > 0 {
			// The console consumer gives no signal when it has resolved "latest"; allow
			// the JVM to start and the first fetch to go out before producing.
			time.Sleep(10 * time.Second)
			if err := j.produce(ctx, a, a.First, a.ProduceAfter); err != nil {
				return res, err
			}
		}
		o := <-done
		for _, line := range strings.Split(o.out, "\n") {
			if m := offsetLine.FindStringSubmatch(strings.TrimRight(line, "\r")); m != nil {
				off, _ := strconv.ParseInt(m[1], 10, 64)
				res.Records = append(res.Records, fetched{off, m[2], m[3]})
			}
		}
		if len(res.Records) == 0 {
			return res, fmt.Errorf("kafka-console-consumer printed no records: %v: %s", o.err, tail(o.out, 400))
		}
	case "offset-for-timestamp":
		for _, ts := range a.Timestamps {
			out, err := j.tool(ctx, "", "org.apache.kafka.tools.GetOffsetShell", append(bs, "--topic", a.Topic, "--time", strconv.FormatInt(ts, 10))...)
			if err != nil {
				return res, fmt.Errorf("kafka-get-offsets: %v: %s", err, tail(out, 400))
			}
			found := false
			for _, line := range strings.Split(out, "\n") {
				parts := strings.Split(strings.TrimSpace(line), ":")
				if len(parts) == 3 && parts[0] == a.Topic && parts[1] == "0" {
					off, perr := strconv.ParseInt(parts[2], 10, 64)
					if perr == nil {
						res.Offsets = append(res.Offsets, off)
						found = true
					}
				}
			}
			if !found {
				return res, fmt.Errorf("kafka-get-offsets printed no offset: %s", tail(out, 400))
			}
		}
	default:
		return res, fmt.Errorf("java-tools: unknown op %s", op)
	}
	return res, nil
}

func (j javaTools) produce(ctx context.Context, a cellArgs, first, count int) error {
	var in strings.Builder
	for i := first; i < first+count; i++ {
		fmt.Fprintf(&in, "%s\t%s\n", recordKey(i), recordValue(a.Topic, i, a.Pad))
	}
	codec := a.Codec
	if codec == "" {
		codec = "none"
	}
	// Idempotence is on by default in the Java producer and is its own cell; it is
	// set explicitly either way, so the plain-acks cells test plain acks.
	args := []string{"--bootstrap-server", a.Bootstrap, "--topic", a.Topic,
		"--command-property", "acks=" + strconv.Itoa(a.Acks),
		"--command-property", "enable.idempotence=" + strconv.FormatBool(a.Idempotent),
		"--compression-codec", codec,
		"--command-property", "client.id=hw-java-tools",
		"--reader-property", "parse.key=true", "--reader-property", "key.separator=\t"}
	out, err := j.tool(ctx, in.String(), "org.apache.kafka.tools.ConsoleProducer", args...)
	if err != nil || strings.Contains(out, "ERROR") && !strings.Contains(out, "main ERROR") {
		return fmt.Errorf("kafka-console-producer: %v: %s", err, tail(out, 400))
	}
	return nil
}
