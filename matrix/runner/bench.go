package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The head-to-head of gate G4: Apache Kafka and Heartwood, one node each, on the
// same machine, driven by Kafka's own performance tools with identical arguments.
//
// Fairness rules built into this file:
//   - every run starts each broker on a fresh data directory and stops it afterwards;
//     only one broker is ever running;
//   - the contenders are interleaved run by run (and the order rotates), so drift in
//     the machine's load hits them equally;
//   - total CPU load is sampled before every timed session and recorded;
//   - durability is like for like: Kafka's default (no fsync per batch) against
//     Heartwood with --fsync never; Heartwood with --fsync always is measured too and
//     reported separately, never compared with Kafka's default;
//   - nothing in either configuration deletes anything during a run.

const (
	benchKafkaPort     = 39601
	benchKafkaCtrlPort = 39602
	benchHeartwoodPort = 39611
	benchRecordSize    = 1024
)

// benchProduceOnly limits a session to start-up, memory and the two producer tests
// (-bench-produce-only): enough to measure a change to the produce path.
var benchProduceOnly bool

type benchContender struct {
	Key   string `json:"key"`
	Name  string `json:"name"`
	Note  string `json:"note"`
	addr  string
	start func(ctx context.Context, dir string) (*proc, *os.File, error)
}

type benchSession struct {
	Run            int                `json:"run"`
	Contender      string             `json:"contender"`
	Started        string             `json:"started,omitempty"`
	LoadBefore     float64            `json:"cpu_load_percent_30s_before"`
	Metrics        map[string]float64 `json:"metrics"`
	Error          string             `json:"error,omitempty"`
	ToolOutputTail map[string]string  `json:"tool_output_tail,omitempty"`
}

type benchStat struct {
	Values []float64 `json:"values"`
	Median float64   `json:"median"`
	Min    float64   `json:"min"`
	Max    float64   `json:"max"`
}

func benchContenders(data, bin, beforeBin string) []*benchContender {
	home := kafkaHome(data)
	kafka := &benchContender{Key: "kafka", Name: "Apache Kafka 4.4.0",
		Note: "single combined KRaft node, -Xms256m -Xmx512m, default flush settings (no fsync per batch), 1 GiB segments",
		addr: fmt.Sprintf("127.0.0.1:%d", benchKafkaPort)}
	kafka.start = func(ctx context.Context, dir string) (*proc, *os.File, error) {
		logDir := filepath.Join(dir, "kafka-logs")
		os.MkdirAll(logDir, 0o755)
		props := fmt.Sprintf(`process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=127.0.0.1:%[1]d
listeners=PLAINTEXT://127.0.0.1:%[2]d,CONTROLLER://127.0.0.1:%[1]d
advertised.listeners=PLAINTEXT://127.0.0.1:%[2]d
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=%[3]s
num.partitions=1
auto.create.topics.enable=false
offsets.topic.replication.factor=1
offsets.topic.num.partitions=4
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
share.coordinator.state.topic.replication.factor=1
share.coordinator.state.topic.min.isr=1
group.initial.rebalance.delay.ms=0
log.retention.ms=-1
log.retention.bytes=-1
log.segment.bytes=1073741824
`, benchKafkaCtrlPort, benchKafkaPort, filepath.ToSlash(filepath.Join(dir, "kafka-data")))
		propsPath := filepath.Join(dir, "server.properties")
		if err := os.WriteFile(propsPath, []byte(props), 0o644); err != nil {
			return nil, nil, err
		}
		var id [16]byte
		rand.Read(id[:])
		format := javaCmd(ctx, data, "256m", "kafka.tools.StorageTool", "format", "--standalone", "-t", base64.RawURLEncoding.EncodeToString(id[:]), "-c", propsPath)
		if out, err := format.CombinedOutput(); err != nil {
			return nil, nil, fmt.Errorf("kafka-storage format: %v\n%s", err, out)
		}
		// Formatting is setup, not start-up: the clock for "time to ready" starts
		// when the broker process is launched, for both contenders.
		cmd := exec.Command(javaExe(), "-Xms256m", "-Xmx512m", "-server", "-XX:+UseG1GC",
			"-XX:MaxGCPauseMillis=20", "-XX:InitiatingHeapOccupancyPercent=35",
			"-XX:+ExplicitGCInvokesConcurrent", "-XX:MaxInlineLevel=15", "-Djava.awt.headless=true",
			"-Dkafka.logs.dir="+logDir,
			"-Dlog4j2.configurationFile="+fileURL(filepath.Join(home, "config", "log4j2.yaml")),
			"-cp", filepath.Join(home, "libs", "*"), "kafka.Kafka", propsPath)
		return benchLaunch(cmd, filepath.Join(dir, "broker.log"))
	}
	hw := func(bin, key, name, fsync, note string) *benchContender {
		c := &benchContender{Key: key, Name: name, Note: note, addr: fmt.Sprintf("127.0.0.1:%d", benchHeartwoodPort)}
		c.start = func(ctx context.Context, dir string) (*proc, *os.File, error) {
			cmd := exec.Command(bin, "start", "--listen", c.addr, "--data", filepath.Join(dir, "heartwood-data"),
				"--fsync", fsync, "--segment-bytes", "1073741824", "--offsets-partitions", "4", "--group-initial-rebalance-delay-ms", "0")
			return benchLaunch(cmd, filepath.Join(dir, "broker.log"))
		}
		return c
	}
	out := []*benchContender{kafka,
		hw(bin, "heartwood", "Heartwood, --fsync never", "never", "like for like with Kafka's default: nothing is synced per batch, 1 GiB segments"),
		hw(bin, "heartwood_fsync", "Heartwood, --fsync always", "always", "every acknowledgement waits for an fsync (group commit); not comparable with Kafka's default, reported separately"),
	}
	if beforeBin != "" {
		// For measuring one optimisation: the same two configurations of an older
		// build, interleaved with the current one.
		out = append(out,
			hw(beforeBin, "before", "Heartwood before the change, --fsync never", "never", "the build named by -bench-before"),
			hw(beforeBin, "before_fsync", "Heartwood before the change, --fsync always", "always", "the build named by -bench-before"))
	}
	return out
}

func benchLaunch(cmd *exec.Cmd, logPath string) (*proc, *os.File, error) {
	lf, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, nil, err
	}
	cmd.Stdout, cmd.Stderr = lf, lf
	pr, err := startProc(cmd)
	if err != nil {
		lf.Close()
		return nil, nil, err
	}
	return pr, lf, nil
}

// brokerReady reports whether the broker answers a Metadata request (version 6,
// every topic) with at least one broker in it: the first moment a client could use it.
func brokerReady(addr string) bool {
	nc, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
	if err != nil {
		return false
	}
	defer nc.Close()
	nc.SetDeadline(time.Now().Add(2 * time.Second))
	req := []byte{0, 0, 0, 0, 0, 3, 0, 6, 0, 0, 0, 1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0}
	binary.BigEndian.PutUint32(req, uint32(len(req)-4))
	if _, err := nc.Write(req); err != nil {
		return false
	}
	var size [4]byte
	if _, err := io.ReadFull(nc, size[:]); err != nil {
		return false
	}
	body := make([]byte, binary.BigEndian.Uint32(size[:]))
	if _, err := io.ReadFull(nc, body); err != nil || len(body) < 12 {
		return false
	}
	// correlation id, throttle time, then the broker array's length.
	return int32(binary.BigEndian.Uint32(body[8:])) >= 1
}

// rss returns a process's resident memory and its peak, in MiB.
func rss(pid int) (now, peak float64) {
	if runtime.GOOS == "windows" {
		out, err := exec.Command("wmic", "process", "where", "ProcessId="+strconv.Itoa(pid), "get", "PeakWorkingSetSize,WorkingSetSize").Output()
		if err != nil {
			return 0, 0
		}
		f := strings.Fields(string(out))
		if len(f) >= 4 {
			p, _ := strconv.ParseFloat(f[2], 64) // PeakWorkingSetSize is in KiB
			w, _ := strconv.ParseFloat(f[3], 64) // WorkingSetSize is in bytes
			return w / (1 << 20), p / 1024
		}
		return 0, 0
	}
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0, 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		f := strings.Fields(line)
		if len(f) >= 2 {
			v, _ := strconv.ParseFloat(f[1], 64)
			switch f[0] {
			case "VmRSS:":
				now = v / 1024
			case "VmHWM:":
				peak = v / 1024
			}
		}
	}
	return now, peak
}

// cpuSeconds returns the CPU time a process has used so far, user and kernel.
func cpuSeconds(pid int) float64 {
	if runtime.GOOS == "windows" {
		out, err := exec.Command("wmic", "process", "where", "ProcessId="+strconv.Itoa(pid), "get", "KernelModeTime,UserModeTime").Output()
		if err != nil {
			return 0
		}
		f := strings.Fields(string(out))
		if len(f) >= 4 {
			k, _ := strconv.ParseFloat(f[2], 64) // both in units of 100 ns
			u, _ := strconv.ParseFloat(f[3], 64)
			return (k + u) / 1e7
		}
		return 0
	}
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0
	}
	// Fields 14 and 15 (utime, stime) follow the command name, which is in brackets.
	f := strings.Fields(string(raw)[strings.LastIndexByte(string(raw), ')')+1:])
	if len(f) < 13 {
		return 0
	}
	u, _ := strconv.ParseFloat(f[11], 64)
	k, _ := strconv.ParseFloat(f[12], 64)
	return (u + k) / 100 // USER_HZ is 100 on every Linux this runs on
}

// cpuLoad samples the machine's total CPU load for about the given number of
// seconds and returns the average in per cent.
func cpuLoad(seconds int) float64 {
	if runtime.GOOS == "windows" {
		sum, n := 0.0, 0
		deadline := time.Now().Add(time.Duration(seconds) * time.Second)
		for time.Now().Before(deadline) {
			out, err := exec.Command("wmic", "cpu", "get", "loadpercentage").Output()
			if err == nil {
				if f := strings.Fields(string(out)); len(f) >= 2 {
					if v, err := strconv.ParseFloat(f[1], 64); err == nil {
						sum += v
						n++
					}
				}
			}
			time.Sleep(time.Second)
		}
		if n == 0 {
			return -1
		}
		return sum / float64(n)
	}
	read := func() (idle, total float64) {
		raw, _ := os.ReadFile("/proc/stat")
		f := strings.Fields(strings.SplitN(string(raw), "\n", 2)[0])
		for i, x := range f[1:] {
			v, _ := strconv.ParseFloat(x, 64)
			total += v
			if i == 3 || i == 4 {
				idle += v
			}
		}
		return idle, total
	}
	i0, t0 := read()
	time.Sleep(time.Duration(seconds) * time.Second)
	i1, t1 := read()
	if t1 == t0 {
		return -1
	}
	return 100 * (1 - (i1-i0)/(t1-t0))
}

var (
	producerLine = regexp.MustCompile(`(\d+) records sent, ([\d.]+) records/sec \(([\d.]+) MB/sec\), ([\d.]+) ms avg latency, ([\d.]+) ms max latency, (\d+) ms 50th, (\d+) ms 95th, (\d+) ms 99th, (\d+) ms 99.9th`)
	e2eAvg       = regexp.MustCompile(`Avg latency: ([\d.]+) ms`)
	e2ePct       = regexp.MustCompile(`50th = (\d+), 99th = (\d+), 99.9th = (\d+)`)
)

func benchTool(ctx context.Context, data, class string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
	defer cancel()
	cmd := javaCmd(ctx, data, "512m", class, args...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	return stripLog4jNoise(out.String()), err
}

// benchOne runs one contender once: start, measure, stop.
func benchOne(ctx context.Context, data string, c *benchContender, dir string, records int, s *benchSession) error {
	m := s.Metrics
	note := func(name, out string) {
		if s.ToolOutputTail == nil {
			s.ToolOutputTail = map[string]string{}
		}
		s.ToolOutputTail[name] = tail(strings.TrimSpace(out), 400)
	}
	began := time.Now()
	pr, lf, err := c.start(ctx, dir)
	if err != nil {
		return err
	}
	defer func() {
		pr.kill()
		lf.Close()
	}()
	for !brokerReady(c.addr) {
		if time.Since(began) > 2*time.Minute {
			return fmt.Errorf("the broker did not become ready in two minutes")
		}
		select {
		case <-pr.done:
			return fmt.Errorf("the broker process exited during start-up")
		case <-time.After(2 * time.Millisecond):
		}
	}
	m["startup_ms"] = float64(time.Since(began).Microseconds()) / 1000
	time.Sleep(3 * time.Second)
	m["idle_rss_mib"], _ = rss(pr.cmd.Process.Pid)

	cl, err := kgo.NewClient(kgo.SeedBrokers(c.addr), kgo.ClientID("hw-bench"))
	if err != nil {
		return err
	}
	adm := kadm.NewClient(cl)
	for _, topic := range []string{"bench-acks1", "bench-acksall", "bench-e2e"} {
		tctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		resp, err := adm.CreateTopic(tctx, 1, 1, nil, topic)
		cancel()
		if err != nil || resp.Err != nil {
			cl.Close()
			return fmt.Errorf("create %s: %v %v", topic, err, resp.Err)
		}
	}
	cl.Close()

	n := strconv.Itoa(records)
	for _, p := range []struct{ topic, acks, prefix string }{{"bench-acks1", "1", "produce_acks1_"}, {"bench-acksall", "all", "produce_acksall_"}} {
		cpuBefore := cpuSeconds(pr.cmd.Process.Pid)
		out, err := benchTool(ctx, data, "org.apache.kafka.tools.ProducerPerformance", "--bootstrap-server", c.addr, "--topic", p.topic,
			"--num-records", n, "--record-size", strconv.Itoa(benchRecordSize), "--throughput", "-1", "--command-property", "acks="+p.acks)
		note(p.prefix+"tool", out)
		g := producerLine.FindAllStringSubmatch(out, -1)
		if err != nil || len(g) == 0 {
			return fmt.Errorf("kafka-producer-perf-test (acks=%s): %v: %s", p.acks, err, tail(out, 300))
		}
		last := g[len(g)-1]
		if last[1] != n {
			return fmt.Errorf("kafka-producer-perf-test (acks=%s) sent %s of %s records", p.acks, last[1], n)
		}
		for i, name := range []string{"records_per_sec", "mb_per_sec", "latency_avg_ms", "latency_max_ms", "latency_p50_ms", "latency_p95_ms", "latency_p99_ms", "latency_p999_ms"} {
			m[p.prefix+name], _ = strconv.ParseFloat(last[i+2], 64)
		}
		// What the broker itself spent on those records, whoever was the bottleneck.
		m[p.prefix+"broker_cpu_s_per_million_records"] = (cpuSeconds(pr.cmd.Process.Pid) - cpuBefore) / float64(records) * 1e6
	}
	if benchProduceOnly {
		m["loaded_rss_mib"], m["peak_rss_mib"] = rss(pr.cmd.Process.Pid)
		return nil
	}
	out, err := benchTool(ctx, data, "org.apache.kafka.tools.ConsumerPerformance", "--bootstrap-server", c.addr, "--topic", "bench-acks1",
		"--num-records", n, "--group", "bench-group", "--timeout", "120000", "--hide-header")
	note("consume_tool", out)
	var row []string
	for _, line := range strings.Split(out, "\n") {
		if f := strings.Split(strings.TrimSpace(line), ","); len(f) >= 6 {
			row = f
		}
	}
	if err != nil || row == nil {
		return fmt.Errorf("kafka-consumer-perf-test: %v: %s", err, tail(out, 300))
	}
	got, _ := strconv.ParseFloat(strings.TrimSpace(row[4]), 64)
	if int(got) < records {
		return fmt.Errorf("kafka-consumer-perf-test consumed %v of %d records", got, records)
	}
	m["consume_mb_per_sec"], _ = strconv.ParseFloat(strings.TrimSpace(row[3]), 64)
	m["consume_records_per_sec"], _ = strconv.ParseFloat(strings.TrimSpace(row[5]), 64)

	out, err = benchTool(ctx, data, "org.apache.kafka.tools.EndToEndLatency", "--bootstrap-server", c.addr, "--topic", "bench-e2e",
		"--num-records", "5000", "--producer-acks", "1", "--record-size", strconv.Itoa(benchRecordSize))
	note("e2e_tool", out)
	avg, pct := e2eAvg.FindStringSubmatch(out), e2ePct.FindStringSubmatch(out)
	if err != nil || avg == nil || pct == nil {
		return fmt.Errorf("kafka-e2e-latency: %v: %s", err, tail(out, 300))
	}
	m["e2e_latency_avg_ms"], _ = strconv.ParseFloat(avg[1], 64)
	for i, name := range []string{"e2e_latency_p50_ms", "e2e_latency_p99_ms", "e2e_latency_p999_ms"} {
		m[name], _ = strconv.ParseFloat(pct[i+1], 64)
	}
	m["loaded_rss_mib"], m["peak_rss_mib"] = rss(pr.cmd.Process.Pid)
	select {
	case <-pr.done:
		return fmt.Errorf("the broker process exited during the run")
	default:
	}
	return nil
}

// bench runs the whole head-to-head and writes reports/bench.json. It returns the
// process exit code.
func bench(ctx context.Context, repo, data, bin, beforeBin, reportPath string, runs, records int, only string, quietLoad float64) int {
	contenders := benchContenders(data, bin, beforeBin)
	if only != "" {
		var keep []*benchContender
		for _, c := range contenders {
			for _, k := range strings.Split(only, ",") {
				if c.Key == strings.TrimSpace(k) {
					keep = append(keep, c)
				}
			}
		}
		contenders = keep
	}
	var sessions []benchSession
	have := map[string]bool{}
	if benchResume {
		sessions = benchLoad(reportPath, records)
		for _, s := range sessions {
			have[fmt.Sprintf("%d/%s", s.Run, s.Contender)] = true
		}
		fmt.Printf("bench: resuming, %d sessions already in %s\n", len(sessions), filepath.Base(reportPath))
	}
	// With a budget the harness never waits while it runs (it may be holding a lock
	// that other work is queued behind): it starts a session only if there is time
	// left for one and the machine is quiet enough right now, and otherwise saves
	// what it has and exits 4, to be resumed later. scripts/bench.sh does the waiting
	// between such slices, by the same load rule, without holding the lock.
	started := time.Now()
	longest := 3 * time.Minute // a guess, replaced by the longest session seen
	timed := false
	accept := quietLoad
	if benchAcceptLoad > 0 {
		accept = benchAcceptLoad
	}
	failed := 0
	for run := 1; run <= runs && ctx.Err() == nil; run++ {
		for i := range contenders {
			// Interleaved, and the order rotates from run to run.
			c := contenders[(i+run-1)%len(contenders)]
			if have[fmt.Sprintf("%d/%s", run, c.Key)] {
				continue
			}
			s := benchSession{Run: run, Contender: c.Key, Metrics: map[string]float64{}}
			if benchBudgetMinutes > 0 {
				budget := time.Duration(benchBudgetMinutes * float64(time.Minute))
				if time.Since(started)+30*time.Second+longest > budget {
					fmt.Printf("bench: no time for another session within %.0f minutes; stopping before run %d of %s. Continue with -bench-resume.\n", benchBudgetMinutes, run, c.Key)
					benchSave(repo, data, bin, reportPath, contenders, sessions, runs, records, quietLoad)
					return 4
				}
				if load := cpuLoad(30); load > accept {
					fmt.Printf("bench: CPU load %.0f%% is above %.0f%%; stopping before run %d of %s rather than waiting. Continue with -bench-resume.\n", load, accept, run, c.Key)
					benchSave(repo, data, bin, reportPath, contenders, sessions, runs, records, quietLoad)
					return 4
				} else {
					s.LoadBefore = load
				}
			}
			// The machine is shared: sample the load before every timed session. The
			// rule is fixed here, not decided per session: measure at once when the
			// load is at or below the quiet level; after ten minutes of waiting accept
			// up to twice that level; and if the machine stays busier than that for
			// forty minutes, stop the benchmark rather than record numbers that say
			// more about the other work than about the brokers. (A session measured
			// at 95% load recorded a sixth of the throughput of its neighbours.)
			for waited := time.Duration(0); benchBudgetMinutes <= 0; waited += 90 * time.Second {
				s.LoadBefore = cpuLoad(30)
				if s.LoadBefore <= quietLoad || (waited >= 10*time.Minute && s.LoadBefore <= 2*quietLoad) || ctx.Err() != nil {
					break
				}
				if waited >= 40*time.Minute {
					fmt.Printf("bench: CPU load has been above %.0f%% for 40 minutes (now %.0f%%); stopping. Run it again when the machine is quieter.\n", 2*quietLoad, s.LoadBefore)
					benchSave(repo, data, bin, reportPath, contenders, sessions, runs, records, quietLoad)
					return 3
				}
				fmt.Printf("bench: CPU load %.0f%% is above %.0f%%; waiting a minute before run %d of %s\n", s.LoadBefore, quietLoad, run, c.Key)
				time.Sleep(60 * time.Second)
			}
			dir := filepath.Join(data, "runs", fmt.Sprintf("bench-%s-%d", c.Key, time.Now().UnixNano()))
			os.MkdirAll(dir, 0o755)
			begun := time.Now()
			s.Started = begun.UTC().Format(time.RFC3339)
			if err := benchOne(ctx, data, c, dir, records, &s); err != nil {
				s.Error = err.Error()
				failed++
			}
			for j := 0; j < 20 && os.RemoveAll(dir) != nil; j++ {
				time.Sleep(250 * time.Millisecond)
			}
			if took := time.Since(begun); took > longest || !timed {
				longest, timed = took, true
			}
			sessions = append(sessions, s)
			fmt.Printf("bench run %d %-16s load %4.0f%%  startup %7.0f ms  idle %6.0f MiB  acks=1 %8.0f rec/s  acks=all %8.0f rec/s  consume %8.0f rec/s  e2e p50 %3.0f ms  %s\n",
				run, c.Key, s.LoadBefore, s.Metrics["startup_ms"], s.Metrics["idle_rss_mib"], s.Metrics["produce_acks1_records_per_sec"],
				s.Metrics["produce_acksall_records_per_sec"], s.Metrics["consume_records_per_sec"], s.Metrics["e2e_latency_p50_ms"], s.Error)
			benchSave(repo, data, bin, reportPath, contenders, sessions, runs, records, quietLoad)
		}
	}
	if failed > 0 {
		return 1
	}
	return 0
}

// Set by flags: see -bench-budget-minutes, -bench-accept-load and -bench-resume.
var (
	benchBudgetMinutes float64
	benchAcceptLoad    float64
	benchResume        bool
)

// benchLoad reads the sessions of an earlier, unfinished invocation out of its
// report, so that the benchmark can be taken in slices. Sessions that failed are
// left out and run again; a report made with other settings is not continued.
func benchLoad(reportPath string, records int) []benchSession {
	raw, err := os.ReadFile(reportPath)
	if err != nil {
		return nil
	}
	var doc struct {
		Settings struct {
			Records     int  `json:"records_per_test"`
			ProduceOnly bool `json:"produce_only"`
		} `json:"settings"`
		Sessions []benchSession `json:"sessions"`
	}
	if json.Unmarshal(raw, &doc) != nil || doc.Settings.Records != records || doc.Settings.ProduceOnly != benchProduceOnly {
		return nil
	}
	var keep []benchSession
	for _, s := range doc.Sessions {
		if s.Error == "" {
			keep = append(keep, s)
		}
	}
	return keep
}

func benchStats(sessions []benchSession, key string) map[string]benchStat {
	by := map[string][]float64{}
	for _, s := range sessions {
		if s.Contender != key || s.Error != "" {
			continue
		}
		for name, v := range s.Metrics {
			by[name] = append(by[name], v)
		}
	}
	out := map[string]benchStat{}
	for name, vs := range by {
		sorted := append([]float64(nil), vs...)
		sort.Float64s(sorted)
		median := sorted[len(sorted)/2]
		if len(sorted)%2 == 0 {
			median = (sorted[len(sorted)/2-1] + sorted[len(sorted)/2]) / 2
		}
		out[name] = benchStat{Values: vs, Median: median, Min: sorted[0], Max: sorted[len(sorted)-1]}
	}
	return out
}

// benchSave writes the report after every session, so an interrupted run leaves
// what it measured.
func benchSave(repo, data, bin, reportPath string, contenders []*benchContender, sessions []benchSession, runs, records int, quietLoad float64) {
	if reportPath == "none" {
		return
	}
	results := map[string]any{}
	for _, c := range contenders {
		results[c.Key] = map[string]any{"name": c.Name, "configuration": c.Note, "stats": benchStats(sessions, c.Key)}
	}
	doc := map[string]any{
		"meta":  meta(repo, "bench"),
		"about": "Gate G4: single node against single node on one machine, Kafka's own kafka-producer-perf-test, kafka-consumer-perf-test and kafka-e2e-latency with identical arguments. One broker runs at a time, each run on a fresh data directory; contenders are interleaved run by run.",
		"settings": map[string]any{"runs": runs, "records_per_test": records, "record_size_bytes": benchRecordSize,
			"producer": "kafka-producer-perf-test --throughput -1 --record-size 1024, acks=1 and acks=all, the tool's default batching",
			"consumer": "kafka-consumer-perf-test over the acks=1 topic", "end_to_end": "kafka-e2e-latency, 5000 records of 1024 bytes, acks=1",
			"tools_heap": "-Xmx512m", "quiet_cpu_load_percent": quietLoad, "produce_only": benchProduceOnly,
			"startup": "process launch to the first Metadata response that lists a broker", "memory": "resident set of the broker process: 3 s after start-up (idle), after the load (loaded), and its peak"},
		"sessions": sessions, "results": results, "complete": len(sessions) == runs*len(contenders),
		"download": benchDownload(data, bin),
	}
	out, _ := json.MarshalIndent(doc, "", "  ")
	os.MkdirAll(filepath.Dir(reportPath), 0o755)
	os.WriteFile(reportPath, append(out, '\n'), 0o644)
}

// benchDownload reports what a user downloads: the Kafka distribution archive and
// the Heartwood binary.
func benchDownload(data, bin string) map[string]any {
	out := map[string]any{}
	// scripts/fetch-kafka.sh leaves the archive next to the unpacked distribution;
	// HEARTWOOD_KAFKA_TGZ points at it when it was fetched some other way.
	tgz := kafkaHome(data) + ".tgz"
	if p := os.Getenv("HEARTWOOD_KAFKA_TGZ"); p != "" {
		tgz = p
	}
	if st, err := os.Stat(tgz); err == nil {
		out["kafka_tgz_bytes"] = st.Size()
		out["kafka_tgz"] = filepath.Base(tgz)
	}
	if st, err := os.Stat(bin); err == nil {
		out["heartwood_binary_bytes"] = st.Size()
		out["heartwood_binary"] = filepath.Base(bin) + " (" + runtime.GOOS + "/" + runtime.GOARCH + ", built by the runner with go build)"
	}
	return out
}
