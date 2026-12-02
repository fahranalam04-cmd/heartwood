package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Milestone 2 operations of the java-tools client, done with Kafka's own
// VerifiableConsumer, VerifiableProducer and kafka-consumer-groups. The verifiable
// tools print one JSON event per line, which is what makes them usable as
// black-box checkers.

// vEvent is one line of a verifiable tool's output.
type vEvent struct {
	Name       string `json:"name"`
	Partitions []struct {
		Topic     string `json:"topic"`
		Partition int    `json:"partition"`
		Count     int    `json:"count"`
		MinOffset int64  `json:"minOffset"`
		MaxOffset int64  `json:"maxOffset"`
	} `json:"partitions"`
	Offsets []struct {
		Topic     string `json:"topic"`
		Partition int    `json:"partition"`
		Offset    int64  `json:"offset"`
	} `json:"offsets"`
	Success   bool   `json:"success"`
	Key       string `json:"key"`
	Value     string `json:"value"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
}

// vConsumer is a running VerifiableConsumer whose events are being followed.
type vConsumer struct {
	proc      *proc
	mu        sync.Mutex
	owned     map[int]bool
	consumed  map[[2]int64]bool
	records   []fetched
	committed int64
	done      chan struct{}
}

func (j javaTools) startConsumer(ctx context.Context, a cellArgs, extra ...string) (*vConsumer, error) {
	args := append([]string{"--bootstrap-server", a.Bootstrap, "--topic", a.Topic, "--group-id", a.Group,
		"--session-timeout", "6000", "--reset-policy", "earliest"}, extra...)
	cmd := javaCmd(ctx, j.data, "256m", "org.apache.kafka.tools.VerifiableConsumer", args...)
	// An explicit pipe, not cmd.StdoutPipe: startProc waits on the process in the
	// background, and Wait would close a StdoutPipe before its last lines are read.
	out, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.Stdout = w
	p, err := startProc(cmd)
	w.Close()
	if err != nil {
		out.Close()
		return nil, err
	}
	v := &vConsumer{proc: p, owned: map[int]bool{}, consumed: map[[2]int64]bool{}, committed: -1, done: make(chan struct{})}
	go func() {
		defer close(v.done)
		defer out.Close()
		sc := bufio.NewScanner(out)
		sc.Buffer(make([]byte, 1<<20), 1<<24)
		for sc.Scan() {
			var e vEvent
			if json.Unmarshal(sc.Bytes(), &e) != nil {
				continue // log4j noise
			}
			v.mu.Lock()
			switch e.Name {
			case "partitions_assigned":
				for _, p := range e.Partitions {
					v.owned[p.Partition] = true
				}
			case "partitions_revoked":
				for _, p := range e.Partitions {
					delete(v.owned, p.Partition)
				}
			case "records_consumed":
				for _, p := range e.Partitions {
					for o := p.MinOffset; o <= p.MaxOffset; o++ {
						v.consumed[[2]int64{int64(p.Partition), o}] = true
					}
				}
			case "record_data":
				v.records = append(v.records, fetched{e.Offset, e.Key, e.Value})
			case "offsets_committed":
				if e.Success {
					for _, o := range e.Offsets {
						if o.Partition == 0 {
							v.committed = o.Offset
						}
					}
				}
			}
			v.mu.Unlock()
		}
	}()
	return v, nil
}

func (j javaTools) groupRebalance(ctx context.Context, a cellArgs) (driverResult, error) {
	var res driverResult
	members := map[string]*vConsumer{}
	defer func() {
		for _, m := range members {
			m.proc.kill()
		}
	}()
	join := func(name string) error {
		v, err := j.startConsumer(ctx, a, "--enable-autocommit")
		if err != nil {
			return err
		}
		members[name] = v
		return nil
	}
	settle := func(live ...string) error {
		deadline := time.Now().Add(90 * time.Second)
		var stableSince time.Time
		for {
			snap := map[string][]int{}
			seen := map[int]bool{}
			ok, total := true, 0
			for _, name := range live {
				m := members[name]
				m.mu.Lock()
				for p := range m.owned {
					snap[name] = append(snap[name], p)
					ok = ok && !seen[p]
					seen[p] = true
					total++
				}
				ok = ok && len(m.owned) > 0
				m.mu.Unlock()
				sort.Ints(snap[name])
			}
			switch {
			case ok && total == a.Partitions && stableSince.IsZero():
				stableSince = time.Now()
			case ok && total == a.Partitions && time.Since(stableSince) > 2*time.Second:
				res.Phases = append(res.Phases, snap)
				return nil
			case !(ok && total == a.Partitions):
				stableSince = time.Time{}
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("assignment did not settle for members %v: %v", live, snap)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	for _, step := range []func() error{
		func() error { return join("A") }, func() error { return join("B") }, func() error { return settle("A", "B") },
		func() error { return join("C") }, func() error { return settle("A", "B", "C") },
		// A leaves the hard way (the process is killed): the group notices when its
		// session times out, six seconds later.
		func() error { members["A"].proc.kill(); return nil }, func() error { return settle("B", "C") },
	} {
		if err := step(); err != nil {
			return res, err
		}
	}
	deadline := time.Now().Add(45 * time.Second)
	for {
		all := map[[2]int64]bool{}
		for _, m := range members {
			m.mu.Lock()
			for k := range m.consumed {
				all[k] = true
			}
			m.mu.Unlock()
		}
		res.Consumed = len(all)
		if res.Consumed >= a.Count || time.Now().After(deadline) {
			return res, nil
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// commitPart consumes with VerifiableConsumer until it has seen Upto records. The
// tool commits synchronously after every batch and reports each commit, so the
// committed offset is whatever its last successful commit says, not a number the
// runner chose.
func (j javaTools) commitPart(ctx context.Context, a cellArgs) (driverResult, error) {
	var res driverResult
	v, err := j.startConsumer(ctx, a, "--max-messages", strconv.FormatInt(a.Upto, 10))
	if err != nil {
		return res, err
	}
	select {
	case <-v.done:
	case <-time.After(90 * time.Second):
	}
	v.proc.kill()
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.committed < 0 {
		return res, fmt.Errorf("kafka VerifiableConsumer reported no successful commit")
	}
	res.Committed = v.committed
	return res, nil
}

var describeLine = regexp.MustCompile(`(?m)^(\S+)\s+(\S+)\s+(\d+)\s+(\d+)\s+(\d+)\s+(\d+)`)

func (j javaTools) resume(ctx context.Context, a cellArgs) (driverResult, error) {
	var res driverResult
	// First what kafka-consumer-groups says: the group is listed, and its position.
	out, err := j.tool(ctx, "", "org.apache.kafka.tools.consumer.group.ConsumerGroupCommand",
		"--bootstrap-server", a.Bootstrap, "--list")
	if err != nil {
		return res, fmt.Errorf("kafka-consumer-groups --list: %v: %s", err, tail(out, 400))
	}
	listed := false
	for _, line := range strings.Fields(out) {
		listed = listed || line == a.Group
	}
	if !listed {
		return res, fmt.Errorf("kafka-consumer-groups --list does not show the group: %s", tail(stripLog4jNoise(out), 400))
	}
	out, err = j.tool(ctx, "", "org.apache.kafka.tools.consumer.group.ConsumerGroupCommand",
		"--bootstrap-server", a.Bootstrap, "--describe", "--group", a.Group)
	if err != nil {
		return res, fmt.Errorf("kafka-consumer-groups --describe: %v: %s", err, tail(out, 400))
	}
	current := int64(-1)
	for _, m := range describeLine.FindAllStringSubmatch(out, -1) {
		if m[1] == a.Group && m[2] == a.Topic && m[3] == "0" {
			current, _ = strconv.ParseInt(m[4], 10, 64)
		}
	}
	if current < 0 {
		return res, fmt.Errorf("kafka-consumer-groups --describe shows no committed offset for the group: %s", tail(stripLog4jNoise(out), 400))
	}
	v, err := j.startConsumer(ctx, a, "--max-messages", strconv.Itoa(a.Count), "--verbose")
	if err != nil {
		return res, err
	}
	select {
	case <-v.done:
	case <-time.After(90 * time.Second):
	}
	v.proc.kill()
	v.mu.Lock()
	defer v.mu.Unlock()
	res.Records = v.records
	if len(res.Records) > 0 && res.Records[0].O != current {
		return res, fmt.Errorf("kafka-consumer-groups reported current offset %d but the consumer resumed at %d", current, res.Records[0].O)
	}
	return res, nil
}

const verifiablePrefix = 7

// produceVerifiable produces with Kafka's VerifiableProducer. The tool reports every
// send and never retries (it sets retries=0, so that each failure is visible), which
// makes it a checker of acknowledgements, not a client for a retry test. Its values
// are "<prefix>.<n>".
func (j javaTools) produceVerifiable(ctx context.Context, a cellArgs) (driverResult, error) {
	var res driverResult
	out, err := j.tool(ctx, "", "org.apache.kafka.tools.VerifiableProducer", "--bootstrap-server", a.Bootstrap,
		"--topic", a.Topic, "--max-messages", strconv.Itoa(a.Count), "--acks", "-1", "--value-prefix", strconv.Itoa(verifiablePrefix))
	if err != nil {
		return res, fmt.Errorf("kafka VerifiableProducer: %v: %s", err, tail(out, 400))
	}
	for _, line := range strings.Split(out, "\n") {
		var e vEvent
		if json.Unmarshal([]byte(strings.TrimSpace(line)), &e) == nil && e.Name == "producer_send_success" {
			res.Acked++
		}
	}
	if res.Acked == 0 {
		return res, fmt.Errorf("kafka VerifiableProducer reported no successful send: %s", tail(stripLog4jNoise(out), 600))
	}
	return res, nil
}

// verifiableIndex reads the record number out of a VerifiableProducer value.
func verifiableIndex(r refRecord) (int, bool) {
	rest, ok := strings.CutPrefix(r.Value, strconv.Itoa(verifiablePrefix)+".")
	if !ok {
		return 0, false
	}
	i, err := strconv.Atoi(rest)
	return i, err == nil
}
