package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// Ports. Deliberately not Kafka's defaults: other work on the machine may be using them.
// Every fixed port of the runner (here, cluster.go, bench.go) is below 32768, the
// start of Linux's ephemeral range (32768-60999), and below Windows' (49152 up).
// Inside that range an outgoing connection can be handed the port as its local
// end, and then the broker cannot bind it. That is the likely (unconfirmed: its
// logs were not kept) reason node 2 of the CI clusters kept failing to start when
// its ports were 39302/39312 and 39402/39412: Linux gives connect() even ports
// first, and node 2's were the only even ones. ports_test.go keeps the rule.
const (
	kafkaClientPort   = 29092 // EXTERNAL listener; advertised as the proxy, so clients always go through it
	kafkaCtrlPort     = 29093
	kafkaInternalPort = 29094
	kafkaRefPort      = 29095 // REF listener: the runner's own reader/writer, kept out of the captures
	proxyPort         = 29192
	heartwoodPort     = 29292
	heartwoodProxy    = 29193 // Heartwood advertises this; clients reach it through the proxy too
)

// broker is a running broker under test.
type broker struct {
	name      string // "kafka" or "heartwood"
	bootstrap string // what clients under test are given
	refAddr   string // what the runner's reference client uses
	nodeID    int32
	proc      *proc
	logFile   *os.File
	proxy     *proxy
	restart   func() error
}

// alive reports whether the broker process is still running.
func (b *broker) alive() bool {
	select {
	case <-b.proc.done:
		return false
	default:
		return true
	}
}

func (b *broker) stop() {
	if b.proxy != nil {
		b.proxy.close()
	}
	b.proc.kill()
	if b.logFile != nil {
		b.logFile.Close()
	}
}

// proc is a child process we started. kill hard-kills exactly that process (never
// anything by name: other work shares this machine) and waits for it to be gone.
type proc struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
	// What startupDiag shows if the process dies before it is up: the logs it
	// writes and the addresses it listens on.
	logs  []string
	ports []string
}

func startProc(cmd *exec.Cmd) (*proc, error) {
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	p := &proc{cmd: cmd, done: make(chan struct{})}
	go func() { p.err = cmd.Wait(); close(p.done) }()
	return p, nil
}

func (p *proc) kill() {
	if p == nil {
		return
	}
	p.cmd.Process.Kill()
	<-p.done
}

// loopbackAddrs turns ports into 127.0.0.1 addresses.
func loopbackAddrs(ports ...int) []string {
	var out []string
	for _, p := range ports {
		out = append(out, fmt.Sprintf("127.0.0.1:%d", p))
	}
	return out
}

func exeName(n string) string {
	if runtime.GOOS == "windows" {
		return n + ".exe"
	}
	return n
}

func kafkaHome(data string) string { return filepath.Join(data, "kafka_2.13-4.4.0") }

// javaCmd runs a class from the Kafka distribution directly with java. This is what
// Kafka's own bin scripts do after computing a classpath; going direct gives one
// process whose PID we own (the .bat wrappers leave a second java.exe behind) and
// is the same on Windows and Linux.
func javaCmd(ctx context.Context, data string, heap string, class string, args ...string) *exec.Cmd {
	home := kafkaHome(data)
	full := []string{"-Xmx" + heap, "-Djava.awt.headless=true",
		"-Dlog4j2.configurationFile=" + fileURL(filepath.Join(home, "config", "tools-log4j2.yaml")),
		"-cp", filepath.Join(home, "libs", "*"), class}
	return exec.CommandContext(ctx, javaExe(), append(full, args...)...)
}

var javaPath string

// javaExe returns the real java binary. On Windows the "java" found on PATH is
// often Oracle's launcher stub, which starts the real JVM as a child; killing the
// stub then leaves the JVM running. Asking the JVM for java.home and starting
// <java.home>/bin/java ourselves gives a process we can actually stop.
func javaExe() string {
	if javaPath != "" {
		return javaPath
	}
	javaPath = "java"
	if home := os.Getenv("JAVA_HOME"); home != "" {
		javaPath = filepath.Join(home, "bin", exeName("java"))
		return javaPath
	}
	out, err := exec.Command("java", "-XshowSettings:properties", "-version").CombinedOutput()
	if err != nil {
		return javaPath
	}
	for _, line := range strings.Split(string(out), "\n") {
		if k, v, ok := strings.Cut(strings.TrimSpace(line), " = "); ok && k == "java.home" {
			javaPath = filepath.Join(strings.TrimSpace(v), "bin", exeName("java"))
		}
	}
	return javaPath
}

func fileURL(p string) string {
	p = filepath.ToSlash(p)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return "file://" + p
}

// startKafka formats a fresh data directory and starts a single combined KRaft
// node. Nothing in the configuration ever deletes a log segment: Apache Kafka on
// Windows shuts itself down on its first segment deletion (spike report).
func startKafka(ctx context.Context, data, runDir string, capture *recorder) (*broker, error) {
	home := kafkaHome(data)
	if _, err := os.Stat(filepath.Join(home, "libs")); err != nil {
		return nil, fmt.Errorf("Kafka not found at %s: run scripts/fetch-kafka.sh", home)
	}
	logDir := filepath.Join(runDir, "kafka-logs")
	dataDir := filepath.Join(runDir, "kafka-data")
	os.MkdirAll(logDir, 0o755)
	props := fmt.Sprintf(`process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=127.0.0.1:%[1]d
listeners=EXTERNAL://127.0.0.1:%[2]d,INTERNAL://127.0.0.1:%[3]d,REF://127.0.0.1:%[4]d,CONTROLLER://127.0.0.1:%[1]d
advertised.listeners=EXTERNAL://127.0.0.1:%[5]d,INTERNAL://127.0.0.1:%[3]d,REF://127.0.0.1:%[4]d
inter.broker.listener.name=INTERNAL
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT,INTERNAL:PLAINTEXT,REF:PLAINTEXT
log.dirs=%[6]s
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
`, kafkaCtrlPort, kafkaClientPort, kafkaInternalPort, kafkaRefPort, proxyPort, filepath.ToSlash(dataDir))
	kafkaAddrs := loopbackAddrs(kafkaCtrlPort, kafkaClientPort, kafkaInternalPort, kafkaRefPort, proxyPort)
	if err := checkPortsFree(kafkaAddrs...); err != nil {
		return nil, err
	}
	propsPath := filepath.Join(runDir, "server.properties")
	if err := os.WriteFile(propsPath, []byte(props), 0o644); err != nil {
		return nil, err
	}
	var id [16]byte
	rand.Read(id[:])
	clusterID := base64.RawURLEncoding.EncodeToString(id[:])
	format := javaCmd(ctx, data, "256m", "kafka.tools.StorageTool", "format", "--standalone", "-t", clusterID, "-c", propsPath)
	if out, err := format.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("kafka-storage format: %v\n%s", err, out)
	}
	b := &broker{name: "kafka", nodeID: 1,
		bootstrap: fmt.Sprintf("127.0.0.1:%d", proxyPort),
		refAddr:   fmt.Sprintf("127.0.0.1:%d", kafkaRefPort)}
	launch := func() error {
		// The JVM flags are the ones Kafka's own kafka-run-class script uses, with
		// the heap the spike found sufficient on this laptop.
		cmd := exec.Command(javaExe(), "-Xms256m", "-Xmx512m", "-server", "-XX:+UseG1GC",
			"-XX:MaxGCPauseMillis=20", "-XX:InitiatingHeapOccupancyPercent=35",
			"-XX:+ExplicitGCInvokesConcurrent", "-XX:MaxInlineLevel=15", "-Djava.awt.headless=true",
			"-Dkafka.logs.dir="+logDir,
			"-Dlog4j2.configurationFile="+fileURL(filepath.Join(home, "config", "log4j2.yaml")),
			"-cp", filepath.Join(home, "libs", "*"), "kafka.Kafka", propsPath)
		lf, err := os.OpenFile(filepath.Join(runDir, "kafka-stdout.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		cmd.Stdout, cmd.Stderr = lf, lf
		pr, err := startProc(cmd)
		if err != nil {
			lf.Close()
			return err
		}
		b.proc, b.logFile = pr, lf
		pr.logs = []string{lf.Name(), filepath.Join(logDir, "server.log")}
		pr.ports = kafkaAddrs
		return waitPort(ctx, pr, fmt.Sprintf("127.0.0.1:%d", kafkaRefPort), 90*time.Second)
	}
	if err := launch(); err != nil {
		b.stop()
		return nil, fmt.Errorf("start kafka: %w (see %s)", err, filepath.Join(runDir, "kafka-stdout.log"))
	}
	b.restart = func() error {
		b.proc.kill()
		b.logFile.Close()
		return launch()
	}
	p, err := startProxy(fmt.Sprintf("127.0.0.1:%d", proxyPort), fmt.Sprintf("127.0.0.1:%d", kafkaClientPort), capture)
	if err != nil {
		b.stop()
		return nil, err
	}
	b.proxy = p
	return b, nil
}

// startHeartwood starts the broker under test on a fresh data directory.
func startHeartwood(ctx context.Context, bin, runDir string, rec *recorder) (*broker, error) {
	addr := fmt.Sprintf("127.0.0.1:%d", heartwoodPort)
	front := fmt.Sprintf("127.0.0.1:%d", heartwoodProxy)
	// As with Kafka, clients reach the broker through the proxy (the broker
	// advertises the proxy's address), so the same faults can be injected on both
	// legs. Heartwood has one listener, so the runner's own reader is told the
	// advertised address as well and its traffic also passes through.
	b := &broker{name: "heartwood", nodeID: 1, bootstrap: front, refAddr: addr}
	if err := checkPortsFree(addr, front); err != nil {
		return nil, err
	}
	launch := func() error {
		cmd := exec.Command(bin, "start", "--listen", addr, "--advertise", front,
			"--group-initial-rebalance-delay-ms", "0", "--data", filepath.Join(runDir, "heartwood-data"))
		lf, err := os.OpenFile(filepath.Join(runDir, "heartwood.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		cmd.Stdout, cmd.Stderr = lf, lf
		pr, err := startProc(cmd)
		if err != nil {
			lf.Close()
			return err
		}
		b.proc, b.logFile = pr, lf
		pr.logs, pr.ports = []string{lf.Name()}, []string{addr}
		return waitPort(ctx, pr, addr, 20*time.Second)
	}
	if err := launch(); err != nil {
		b.stop()
		return nil, fmt.Errorf("start heartwood: %w (see %s)", err, filepath.Join(runDir, "heartwood.log"))
	}
	b.restart = func() error {
		b.proc.kill()
		b.logFile.Close()
		return launch()
	}
	p, err := startProxy(front, addr, rec)
	if err != nil {
		b.stop()
		return nil, err
	}
	b.proxy = p
	return b, nil
}

// waitPort waits until addr accepts TCP connections or the process exits.
func waitPort(ctx context.Context, p *proc, addr string, limit time.Duration) error {
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		select {
		case <-p.done:
			return fmt.Errorf("process exited during start-up: %v%s", p.err, startupDiag(p))
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		c, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if err == nil {
			c.Close()
			return nil
		}
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("%s did not open within %v%s", addr, limit, startupDiag(p))
}

func fileSize(path string) int64 {
	if st, err := os.Stat(path); err == nil {
		return st.Size()
	}
	return 0
}

// brokerSaid returns the warnings and errors (and the acks=0 connection closes,
// which Kafka logs at INFO) that a broker log gained after byte offset from,
// shortened to what fits in a cell's detail.
func brokerSaid(path string, from int64) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	if _, err := f.Seek(from, 0); err != nil {
		return ""
	}
	raw := make([]byte, 1<<20)
	n, _ := f.Read(raw)
	var keep []string
	lines := strings.Split(string(raw[:n]), "\n")
	for i, line := range lines {
		if strings.Contains(line, " WARN ") || strings.Contains(line, " ERROR ") || strings.Contains(line, "with ack=0") {
			line = strings.TrimSpace(line)
			if strings.Contains(line, "with ack=0") && i+1 < len(lines) {
				line += " " + strings.TrimSpace(lines[i+1]) // "Topic and partition to exceptions: ..."
			}
			keep = append(keep, line)
		}
	}
	if len(keep) > 3 {
		keep = keep[len(keep)-3:]
	}
	return tail(strings.Join(keep, " || "), 700)
}
