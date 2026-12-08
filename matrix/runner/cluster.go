package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Three-node clusters, for the failover cells of the matrix and for the chaos
// test. Clients connect to the nodes directly (no proxy): the fault here is a
// killed process.

const (
	clusterNodes     = 3
	hwClusterPort    = 29301 // client ports 29301..29303, peer ports 29311..29313
	kafkaClusterPort = 29401 // broker ports 29401..29403, controller ports 29411..29413
)

type clusterNode struct {
	id       int32
	addr     string // client address
	peerAddr string // the second port it listens on: Heartwood's peer port, Kafka's controller port
	ip       string
	proc     *proc
	logFile  *os.File
	launch   func() error
}

type cluster struct {
	name  string // "kafka" or "heartwood"
	nodes []*clusterNode
}

func (c *cluster) bootstrap() string {
	var addrs []string
	for _, n := range c.nodes {
		addrs = append(addrs, n.addr)
	}
	return strings.Join(addrs, ",")
}

func (c *cluster) node(id int32) *clusterNode {
	for _, n := range c.nodes {
		if n.id == id {
			return n
		}
	}
	return nil
}

// kill stops a node the hard way: the process is terminated, nothing is flushed.
func (n *clusterNode) kill() {
	if n.proc != nil {
		n.proc.kill()
		n.proc = nil
	}
	if n.logFile != nil {
		n.logFile.Close()
		n.logFile = nil
	}
}

func (c *cluster) stop() {
	for _, n := range c.nodes {
		n.kill()
	}
}

// checkPortsFree checks every port of every node once, before the first launch
// (not on restarts after a kill).
func (c *cluster) checkPortsFree() error {
	for _, n := range c.nodes {
		if err := checkPortsFree(n.addr, n.peerAddr); err != nil {
			return fmt.Errorf("%s node %d: %w", c.name, n.id, err)
		}
	}
	return nil
}

func (c *cluster) client(opts ...kgo.Opt) (*kgo.Client, error) {
	base := []kgo.Opt{kgo.SeedBrokers(strings.Split(c.bootstrap(), ",")...), kgo.ClientID("hw-runner")}
	return kgo.NewClient(append(base, opts...)...)
}

// leader asks the cluster which node leads partition 0 of a topic.
func (c *cluster) leader(ctx context.Context, topic string) (int32, error) {
	cl, err := c.client()
	if err != nil {
		return -1, err
	}
	defer cl.Close()
	deadline := time.Now().Add(30 * time.Second)
	for {
		tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		md, err := kadm.NewClient(cl).Metadata(tctx, topic)
		cancel()
		if err == nil {
			if t, ok := md.Topics[topic]; ok && t.Err == nil {
				if p, ok := t.Partitions[0]; ok && p.Err == nil && p.Leader >= 0 {
					return p.Leader, nil
				}
			}
		}
		if time.Now().After(deadline) {
			return -1, fmt.Errorf("no leader for %s-0 after 30 s (last error: %v)", topic, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// createTopic creates a topic replicated on all three nodes and waits for a leader.
func (c *cluster) createTopic(ctx context.Context, topic string, partitions int32) error {
	cl, err := c.client()
	if err != nil {
		return err
	}
	defer cl.Close()
	deadline := time.Now().Add(60 * time.Second)
	for {
		tctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		resp, err := kadm.NewClient(cl).CreateTopic(tctx, partitions, clusterNodes, nil, topic)
		cancel()
		if err == nil && (resp.Err == nil || strings.Contains(resp.Err.Error(), "TOPIC_ALREADY_EXISTS")) {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("creating %s: %v %v", topic, err, resp.Err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	_, err = c.leader(ctx, topic)
	return err
}

// nodeIP is the loopback address of node i (0-based). Normally every node is on
// 127.0.0.1. For the network-partition test each node gets its own address in
// 127.0.0.0/8 and makes its peer connections from it, so that a firewall rule can
// cut one node off from the others while clients (on 127.0.0.1) still reach it.
func nodeIP(i int, spread bool) string {
	if spread {
		return fmt.Sprintf("127.0.0.%d", i+2)
	}
	return "127.0.0.1"
}

func startHeartwoodCluster(ctx context.Context, bin, runDir string, spread bool) (*cluster, error) {
	c := &cluster{name: "heartwood"}
	var list []string
	for i := 0; i < clusterNodes; i++ {
		list = append(list, fmt.Sprintf("%d=%s:%d/%s:%d", i+1, nodeIP(i, spread), hwClusterPort+i, nodeIP(i, spread), hwClusterPort+10+i))
	}
	for i := 0; i < clusterNodes; i++ {
		n := &clusterNode{id: int32(i + 1), addr: fmt.Sprintf("%s:%d", nodeIP(i, spread), hwClusterPort+i), ip: nodeIP(i, spread),
			peerAddr: fmt.Sprintf("%s:%d", nodeIP(i, spread), hwClusterPort+10+i)}
		dir := filepath.Join(runDir, fmt.Sprintf("heartwood-%d", i+1))
		n.launch = func() error {
			cmd := exec.Command(bin, "start", "--node-id", strconv.Itoa(int(n.id)), "--listen", n.addr, "--cluster", strings.Join(list, ","),
				"--election-timeout-ms", "500", "--heartbeat-ms", "50", "--offsets-partitions", "4",
				"--group-initial-rebalance-delay-ms", "0", "--data", dir)
			if spread {
				cmd.Args = append(cmd.Args, "--peer-bind", n.ip)
			}
			lf, err := os.OpenFile(dir+".log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
			if err != nil {
				return err
			}
			cmd.Stdout, cmd.Stderr = lf, lf
			pr, err := startProc(cmd)
			if err != nil {
				lf.Close()
				return err
			}
			n.proc, n.logFile = pr, lf
			pr.logs, pr.ports = []string{lf.Name()}, []string{n.addr, n.peerAddr}
			return waitPort(ctx, pr, n.addr, 20*time.Second)
		}
		c.nodes = append(c.nodes, n)
	}
	if err := c.checkPortsFree(); err != nil {
		return nil, err
	}
	for _, n := range c.nodes {
		if err := n.launch(); err != nil {
			c.stop()
			return nil, fmt.Errorf("start heartwood node %d (run directory %s): %w", n.id, runDir, err)
		}
	}
	return c, nil
}

// startKafkaCluster formats and starts three combined KRaft nodes with small
// heaps. Nothing in the configuration ever deletes a log segment (Kafka on Windows
// shuts down when it does).
func startKafkaCluster(ctx context.Context, data, runDir string) (*cluster, error) {
	home := kafkaHome(data)
	if _, err := os.Stat(filepath.Join(home, "libs")); err != nil {
		return nil, fmt.Errorf("Kafka not found at %s: run scripts/fetch-kafka.sh", home)
	}
	c := &cluster{name: "kafka"}
	var voters []string
	for i := 0; i < clusterNodes; i++ {
		voters = append(voters, fmt.Sprintf("%d@127.0.0.1:%d", i+1, kafkaClusterPort+10+i))
	}
	var id [16]byte
	rand.Read(id[:])
	clusterID := base64.RawURLEncoding.EncodeToString(id[:])
	for i := 0; i < clusterNodes; i++ {
		n := &clusterNode{id: int32(i + 1), addr: fmt.Sprintf("127.0.0.1:%d", kafkaClusterPort+i), peerAddr: fmt.Sprintf("127.0.0.1:%d", kafkaClusterPort+10+i)}
		logDir := filepath.Join(runDir, fmt.Sprintf("kafka-%d-logs", i+1))
		os.MkdirAll(logDir, 0o755)
		props := fmt.Sprintf(`process.roles=broker,controller
node.id=%[1]d
controller.quorum.voters=%[2]s
listeners=PLAINTEXT://%[3]s,CONTROLLER://127.0.0.1:%[4]d
advertised.listeners=PLAINTEXT://%[3]s
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=%[5]s
num.partitions=1
default.replication.factor=3
min.insync.replicas=2
auto.create.topics.enable=false
offsets.topic.replication.factor=3
offsets.topic.num.partitions=4
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
share.coordinator.state.topic.replication.factor=3
share.coordinator.state.topic.min.isr=2
group.initial.rebalance.delay.ms=0
log.retention.ms=-1
log.retention.bytes=-1
log.segment.bytes=1073741824
`, i+1, strings.Join(voters, ","), n.addr, kafkaClusterPort+10+i, filepath.ToSlash(filepath.Join(runDir, fmt.Sprintf("kafka-%d-data", i+1))))
		propsPath := filepath.Join(runDir, fmt.Sprintf("kafka-%d.properties", i+1))
		if err := os.WriteFile(propsPath, []byte(props), 0o644); err != nil {
			return nil, err
		}
		format := javaCmd(ctx, data, "128m", "kafka.tools.StorageTool", "format", "-t", clusterID, "-c", propsPath)
		if out, err := format.CombinedOutput(); err != nil {
			return nil, fmt.Errorf("kafka-storage format (node %d): %v\n%s", i+1, err, out)
		}
		n.launch = func() error {
			cmd := exec.Command(javaExe(), "-Xms128m", "-Xmx256m", "-server", "-XX:+UseG1GC", "-Djava.awt.headless=true",
				"-Dkafka.logs.dir="+logDir,
				"-Dlog4j2.configurationFile="+fileURL(filepath.Join(home, "config", "log4j2.yaml")),
				"-cp", filepath.Join(home, "libs", "*"), "kafka.Kafka", propsPath)
			lf, err := os.OpenFile(filepath.Join(runDir, fmt.Sprintf("kafka-%d-stdout.log", n.id)), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
			if err != nil {
				return err
			}
			cmd.Stdout, cmd.Stderr = lf, lf
			pr, err := startProc(cmd)
			if err != nil {
				lf.Close()
				return err
			}
			n.proc, n.logFile = pr, lf
			pr.logs, pr.ports = []string{lf.Name(), filepath.Join(logDir, "server.log")}, []string{n.addr, n.peerAddr}
			return nil // a node of a quorum only opens its broker port once the quorum exists
		}
		c.nodes = append(c.nodes, n)
	}
	if err := c.checkPortsFree(); err != nil {
		return nil, err
	}
	for _, n := range c.nodes {
		if err := n.launch(); err != nil {
			c.stop()
			return nil, fmt.Errorf("start kafka node %d: %w", n.id, err)
		}
	}
	for _, n := range c.nodes {
		if err := waitPort(ctx, n.proc, n.addr, 120*time.Second); err != nil {
			c.stop()
			return nil, fmt.Errorf("kafka node %d (run directory %s): %w", n.id, runDir, err)
		}
	}
	return c, nil
}

// restart brings a killed node back and waits for its client port.
func (c *cluster) restart(ctx context.Context, n *clusterNode) error {
	if err := n.launch(); err != nil {
		return err
	}
	return waitPort(ctx, n.proc, n.addr, 120*time.Second)
}

// ---------------------------------------------------------------- the failover cell

const (
	failoverCount  = 300
	failoverPaceMs = 20
	// The leader is killed once the log shows the client is in mid-stream: at
	// least this many records written, and well short of all of them.
	failoverKillAfter = 30
)

// progress returns the partition's current end offset, or -1 if it cannot be read
// right now.
func (c *cluster) progress(ctx context.Context, adm *kadm.Client, topic string) int64 {
	tctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	offs, err := adm.ListEndOffsets(tctx, topic)
	if err != nil {
		return -1
	}
	if o, ok := offs.Lookup(topic, 0); ok && o.Err == nil {
		return o.Offset
	}
	return -1
}

// cellFailoverProduce: a client produces records one at a time with acks=all while
// the harness kills the leader of the partition it is writing to. The client must
// carry on by itself; afterwards every record it reported as acknowledged must be
// in the log, and none more than once unless the client's own application code
// had to send it again.
func cellFailoverProduce(ctx context.Context, c *cluster, cl client, clientID, runID string) error {
	topic := fmt.Sprintf("hw-%s-failover-%s", clientID, runID)
	if err := c.createTopic(ctx, topic, 1); err != nil {
		return fmt.Errorf("harness could not create the topic: %w", err)
	}
	leader, err := c.leader(ctx, topic)
	if err != nil {
		return err
	}
	victim := c.node(leader)
	if victim == nil {
		return fmt.Errorf("the cluster reports leader %d, which is not one of its nodes", leader)
	}
	type outcome struct {
		res driverResult
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := cl.run(ctx, "failover-produce", cellArgs{Bootstrap: c.bootstrap(), Topic: topic, Count: failoverCount, PaceMs: failoverPaceMs, Acks: -1, Idempotent: true})
		done <- outcome{res, err}
	}()
	// Watch the log and kill the leader while the client is in mid-stream. A fixed
	// delay would not do: a client that takes long to start would meet a cluster
	// whose leader was already gone, and the test would pass without a failover.
	watch, err := c.client()
	if err != nil {
		return err
	}
	adm := kadm.NewClient(watch)
	var out outcome
	killed, atKill, finished := false, int64(0), false
	deadline := time.Now().Add(60 * time.Second)
	for !killed && !finished && time.Now().Before(deadline) {
		select {
		case out = <-done:
			finished = true
		case <-time.After(100 * time.Millisecond):
			if n := c.progress(ctx, adm, topic); n >= failoverKillAfter {
				atKill = n
				victim.kill()
				killed = true
			}
		}
	}
	watch.Close()
	if !finished {
		out = <-done
	}
	// Whatever happened, the cluster is made whole again for the next cell.
	if killed {
		if rerr := c.restart(ctx, victim); rerr != nil {
			return fmt.Errorf("restarting node %d: %w", victim.id, rerr)
		}
	}
	if out.err != nil {
		return out.err
	}
	if !killed {
		return fmt.Errorf("the leader was never killed: the client finished, or wrote nothing for a minute; the test did not test anything")
	}
	acked := out.res.AckedIDs
	if len(acked) == 0 {
		return fmt.Errorf("the client reported no acknowledged record")
	}
	// Kafka's VerifiableProducer never retries, so it cannot be asked to get every
	// record through; the library clients can.
	return checkFailover(ctx, c, topic, acked, out.res.Resent, clientID != "java-tools", int(atKill))
}

// checkFailover reads the topic back and judges it against what the client reported.
func checkFailover(ctx context.Context, c *cluster, topic string, acked, resent []int, requireAll bool, atKill int) error {
	rc, err := c.client(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		return err
	}
	defer rc.Close()
	end, err := endOffset(ctx, c, topic, 0)
	if err != nil {
		return fmt.Errorf("independent read: %w", err)
	}
	var keys []string
	deadline := time.Now().Add(60 * time.Second)
	for int64(len(keys)) < end && time.Now().Before(deadline) {
		pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		fs := rc.PollFetches(pctx)
		cancel()
		fs.EachRecord(func(r *kgo.Record) {
			if r.Offset != int64(len(keys)) {
				keys = append(keys, fmt.Sprintf("<offset %d after %d records>", r.Offset, len(keys)))
				return
			}
			key := string(r.Key)
			if i, ok := verifiableIndex(refRecord{Value: string(r.Value)}); ok && r.Key == nil {
				key = recordKey(i) // Kafka's VerifiableProducer writes no key; its value carries the number
			}
			keys = append(keys, key)
		})
	}
	if int64(len(keys)) != end {
		return fmt.Errorf("independent read: got %d of %d records", len(keys), end)
	}
	return judgeFailover(keys, acked, resent, requireAll, atKill)
}

// judgeFailover is the cell's checker, kept apart so that it can be shown to fail
// (checkers_test.go).
func judgeFailover(keys []string, acked, resent []int, requireAll bool, atKill int) error {
	if atKill < failoverKillAfter || atKill >= failoverCount*8/10 {
		return fmt.Errorf("the leader was killed with %d of %d records in the log: not while the client was in mid-stream, so no failover was tested", atKill, failoverCount)
	}
	count := map[string]int{}
	for _, k := range keys {
		if strings.HasPrefix(k, "<offset") {
			return fmt.Errorf("the log has a gap or repeats an offset: %s", k)
		}
		count[k]++
	}
	again := map[int]bool{}
	for _, i := range resent {
		again[i] = true
	}
	sort.Ints(acked)
	for _, i := range acked {
		switch n := count[recordKey(i)]; {
		case n == 0:
			return fmt.Errorf("record %d was acknowledged (acks=all) and is not in the log after the failover", i)
		case n > 1 && !again[i]:
			return fmt.Errorf("record %d is in the log %d times although the client never sent it again itself", i, n)
		}
	}
	if requireAll && len(acked) != failoverCount {
		return fmt.Errorf("the client got %d of %d records acknowledged: it did not carry on after the failover", len(acked), failoverCount)
	}
	if last := acked[len(acked)-1]; last < failoverCount*8/10 {
		return fmt.Errorf("nothing after record %d was acknowledged: the client did not recover from the failover", last)
	}
	return nil
}

func endOffset(ctx context.Context, c *cluster, topic string, partition int32) (int64, error) {
	cl, err := c.client()
	if err != nil {
		return 0, err
	}
	defer cl.Close()
	deadline := time.Now().Add(30 * time.Second)
	for {
		tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		offs, err := kadm.NewClient(cl).ListEndOffsets(tctx, topic)
		cancel()
		if err == nil {
			if o, ok := offs.Lookup(topic, partition); ok && o.Err == nil {
				return o.Offset, nil
			}
		}
		if time.Now().After(deadline) {
			return 0, fmt.Errorf("end offset of %s: %v", topic, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// clusterLeg runs what needs three nodes: the failover cells of the matrix, or the
// chaos test. It returns the process exit code.
func clusterLeg(ctx context.Context, target, data, runDir, bin, repo string, def *matrixDef, rep *report, reportPath, runID, clientsFlag string,
	chaosKills, chaosPartitions int, keep bool, want func(list, id string) bool) int {
	var c *cluster
	var err error
	if target == "kafka" {
		c, err = startKafkaCluster(ctx, data, runDir)
	} else {
		// HEARTWOOD_CHAOS_SPREAD=1 puts the nodes on separate loopback addresses
		// without any partition, which is how that part of the partition variant is
		// checked on machines that have no iptables.
		c, err = startHeartwoodCluster(ctx, bin, runDir, chaosPartitions > 0 || os.Getenv("HEARTWOOD_CHAOS_SPREAD") == "1")
	}
	cleanup := func() {
		if c != nil {
			c.stop()
		}
		if !keep {
			for i := 0; i < 20 && os.RemoveAll(runDir) != nil; i++ {
				time.Sleep(250 * time.Millisecond)
			}
		}
	}
	if err != nil {
		// The run directory holds the nodes' logs: keep it (CI uploads its logs when
		// the job fails). The error itself already carries their last lines.
		fmt.Fprintln(os.Stderr, "hw-matrix:", err)
		fmt.Fprintln(os.Stderr, "hw-matrix: run directory kept:", runDir)
		return 2
	}
	leg := rep.Legs[target]
	if leg == nil {
		leg = &legReport{Cells: map[string]cellResult{}, Meta: meta(repo, target)}
		rep.Legs[target] = leg
	}
	if leg.Extras == nil {
		leg.Extras = map[string]any{}
	}
	ran, failed := 0, 0
	if chaosKills > 0 || chaosPartitions > 0 {
		res := chaosTest(ctx, c, chaosKills, chaosPartitions, runID)
		res["meta"] = meta(repo, target)
		name := "chaos"
		if chaosPartitions > 0 {
			name = "chaos-partitions" // kept apart: it only runs on Linux, in CI
		}
		leg.Extras[name] = res
		detail := res["detail"]
		if detail == nil {
			detail = fmt.Sprintf("%v kills, %v partitions, %v records acknowledged, %v lost, %v duplicates, %v unknown outcomes", res["kills"], res["partitions"],
				res["records_acknowledged"], res["acknowledged_records_lost"], res["duplicates"], res["sends_with_unknown_outcome"])
		}
		fmt.Printf("%-9s %-24s %-22s %v  %v\n", target, "(chaos)", "hard kills", res["status"], detail)
		if res["status"] != "pass" {
			failed++
		}
	} else {
		leg.Extras["cluster-run"] = meta(repo, target)
		clients := buildClients(repo, data)
		for _, cdef := range def.Clients {
			if !want(clientsFlag, cdef.ID) || ctx.Err() != nil {
				continue
			}
			start := time.Now()
			err := cellFailoverProduce(ctx, c, clients[cdef.ID], cdef.ID, runID)
			res := cellResult{Status: "pass", Seconds: float64(time.Since(start).Milliseconds()) / 1000}
			if err != nil {
				res.Status, res.Detail = "fail", err.Error()
				failed++
			}
			ran++
			leg.Cells[cdef.ID+"/failover-produce"] = res
			fmt.Printf("%-9s %-24s %-22s %-4s %5.1fs  %s\n", target, cdef.ID, "failover-produce", res.Status, res.Seconds, res.Detail)
		}
	}
	cleanup()
	summarize(def, rep)
	if reportPath != "none" {
		saveReport(reportPath, rep)
	}
	if chaosKills > 0 || chaosPartitions > 0 {
		// The chaos test is one check, not matrix cells; say so instead of "0 cells".
		fmt.Printf("%s chaos test: %d failed\n", target, failed)
	} else {
		fmt.Printf("%s cluster leg: ran %d cells, %d failed\n", target, ran, failed)
		if ran == 0 {
			// A cluster leg that ran nothing must not look like a pass.
			fmt.Fprintln(os.Stderr, "hw-matrix: the cluster leg ran no cell (does -clients name a client of the matrix?)")
			return 1
		}
	}
	if failed > 0 {
		return 1
	}
	return 0
}
