// Command heartwood is the Heartwood broker.
//
//	heartwood start [flags]        run a broker
//	heartwood api-versions         print the API keys and versions it serves
//	heartwood version
//
// Configuration comes from, in increasing precedence: built-in defaults, a file
// of key=value lines (--config), environment variables (HEARTWOOD_<KEY>), flags.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
	"github.com/fahranalam04-cmd/heartwood/internal/server"
)

// version is set at release builds with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "start":
		if err := start(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "heartwood:", err)
			os.Exit(1)
		}
	case "api-versions":
		if len(os.Args) > 2 && os.Args[2] == "--markdown" {
			fmt.Print(core.SupportedMarkdown())
			return
		}
		for _, a := range core.ServedAPIs() {
			fmt.Printf("%-28s key %-3d versions %d-%d\n", a.Name, a.Key, a.Min, a.Max)
		}
	case "version", "--version":
		fmt.Println("heartwood", version)
	case "probe":
		// A health check for images without a shell: exit 0 if the URL answers 200.
		if len(os.Args) != 3 {
			fmt.Fprintln(os.Stderr, "usage: heartwood probe http://host:port/readyz")
			os.Exit(2)
		}
		if err := probe(os.Args[2]); err != nil {
			fmt.Fprintln(os.Stderr, "heartwood probe:", err)
			os.Exit(1)
		}
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage:
  heartwood start [--listen host:port] [--advertise host:port] [--data dir] [--fsync always|interval=<ms>|never] [--config file]
                  [--admin host:port] [--node-id n|auto --cluster "1=host:port/host:port,2=...,3=..."]
  heartwood api-versions [--markdown]
  heartwood probe <url>
  heartwood version

Run "heartwood start --help" for every option.`)
}

// option is one configuration setting, settable by file, environment or flag.
type option struct {
	name, def, help string
}

var options = []option{
	{"listen", "127.0.0.1:9092", "address to listen on"},
	{"advertise", "", "address clients are told to connect to (default: the listen address)"},
	{"data", "heartwood-data", "data directory"},
	{"node-id", "1", "this node's id, or auto: one more than the number after the last '-' of the host name (heartwood-0 is node 1, as in a Kubernetes StatefulSet)"},
	{"admin", "", "address for the admin HTTP listener: /metrics, /healthz, /readyz and the web console at / (empty: none). It has no authentication"},
	{"fsync", "always", "when appended records are synced to disk: always (before acknowledging; group commit), interval=<ms> (on a timer; acknowledgements do not wait, as in Kafka's default), or never"},
	{"segment-bytes", "268435456", "size at which a log segment is sealed and a new one started"},
	{"retention-ms", "604800000", "default topic retention by time; -1 keeps everything"},
	{"retention-bytes", "-1", "default topic retention by size per partition; -1 for no limit"},
	{"retention-check-ms", "300000", "how often retention runs"},
	{"default-partitions", "1", "partition count for topics created without one"},
	{"max-message-bytes", "1048588", "largest record batch accepted"},
	{"offsets-partitions", "8", "partitions of the __consumer_offsets topic; fixed when the topic is first created"},
	{"group-initial-rebalance-delay-ms", "3000", "how long a new consumer group waits for more members before its first assignment"},
	{"cluster", "", "every node of the cluster, the same list on every node: id=client-host:port/peer-host:port, comma separated (empty: a single-node broker)"},
	{"peer-listen", "", "address to listen on for the other nodes (default: this node's peer address in --cluster)"},
	{"peer-bind", "", "local IP address to make outgoing peer connections from (default: chosen by the system)"},
	{"election-timeout-ms", "1000", "base Raft election timeout; each timeout is drawn between one and two times this"},
	{"heartbeat-ms", "100", "how often a leader contacts its followers"},
	{"log-format", "text", "log output format: text or json"},
	{"log-level", "info", "least severe log level written: debug, info, warn or error"},
}

// nodeIDFromHost derives a node id from a host name ending in -<n>: n+1. It is
// how a StatefulSet's pods, named <set>-0, <set>-1, ..., get ids 1, 2, ....
func nodeIDFromHost(host string) (int64, error) {
	host, _, _ = strings.Cut(host, ".")
	i := strings.LastIndexByte(host, '-')
	n, err := strconv.ParseInt(host[i+1:], 10, 32)
	if i < 0 || err != nil || n < 0 {
		return 0, fmt.Errorf("--node-id auto: host name %q does not end in -<number>", host)
	}
	return n + 1, nil
}

// clusterNodes parses --cluster into the nodes' client addresses (for the core)
// and peer addresses (for the server).
func clusterNodes(text string) ([]core.Peer, map[int32]string, error) {
	if strings.TrimSpace(text) == "" {
		return nil, nil, nil
	}
	var peers []core.Peer
	addrs := map[int32]string{}
	for _, item := range strings.Split(text, ",") {
		bad := fmt.Errorf("--cluster: %q is not id=client-host:port/peer-host:port", item)
		idText, rest, ok := strings.Cut(strings.TrimSpace(item), "=")
		client, peer, ok2 := strings.Cut(rest, "/")
		id, err := strconv.Atoi(idText)
		if !ok || !ok2 || err != nil || id < 0 {
			return nil, nil, bad
		}
		host, portText, err := net.SplitHostPort(client)
		port, perr := strconv.Atoi(portText)
		if _, _, err2 := net.SplitHostPort(peer); err != nil || perr != nil || err2 != nil || host == "" || port == 0 {
			return nil, nil, bad
		}
		if _, dup := addrs[int32(id)]; dup {
			return nil, nil, fmt.Errorf("--cluster: node %d is listed twice", id)
		}
		peers = append(peers, core.Peer{ID: int32(id), Host: host, Port: int32(port)})
		addrs[int32(id)] = peer
	}
	return peers, addrs, nil
}

// settings resolves every option from, in increasing precedence: its default, the
// config file, the environment, the command line.
func settings(args []string, getenv func(string) (string, bool)) (map[string]string, error) {
	fs := flag.NewFlagSet("heartwood start", flag.ContinueOnError)
	configFile := fs.String("config", "", "file of key=value lines; keys are the option names below")
	flags := map[string]*string{}
	for _, o := range options {
		flags[o.name] = fs.String(o.name, "", o.help+" (default "+strconv.Quote(o.def)+")")
	}
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	values := map[string]string{}
	for _, o := range options {
		values[o.name] = o.def
	}
	if *configFile != "" {
		f, err := os.Open(*configFile)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		sc := bufio.NewScanner(f)
		for line := 1; sc.Scan(); line++ {
			text := strings.TrimSpace(sc.Text())
			if text == "" || strings.HasPrefix(text, "#") {
				continue
			}
			k, v, ok := strings.Cut(text, "=")
			k = strings.TrimSpace(k)
			if _, known := values[k]; !ok || !known {
				return nil, fmt.Errorf("%s:%d: unknown or malformed setting %q", *configFile, line, text)
			}
			values[k] = strings.TrimSpace(v)
		}
	}
	for _, o := range options {
		if v, ok := getenv("HEARTWOOD_" + strings.ToUpper(strings.ReplaceAll(o.name, "-", "_"))); ok {
			values[o.name] = v
		}
		if *flags[o.name] != "" {
			values[o.name] = *flags[o.name]
		}
	}
	return values, nil
}

// coreConfig turns resolved settings into the node's configuration.
func coreConfig(values map[string]string) (core.Config, error) {
	cc := core.DefaultConfig()
	var err error
	num := func(name string) int64 {
		v, perr := strconv.ParseInt(values[name], 10, 64)
		if perr != nil && err == nil {
			err = fmt.Errorf("--%s: %q is not a number", name, values[name])
		}
		return v
	}
	if values["node-id"] == "auto" {
		id, herr := nodeIDFromHost(values["hostname"])
		if herr != nil {
			return cc, herr
		}
		cc.NodeID = int32(id)
	} else {
		cc.NodeID = int32(num("node-id"))
	}
	cc.Log.SegmentBytes = num("segment-bytes")
	cc.Log.RetentionMs = num("retention-ms")
	cc.Log.RetentionBytes = num("retention-bytes")
	cc.RetentionCheckMs = num("retention-check-ms")
	cc.DefaultPartitions = int32(num("default-partitions"))
	cc.MaxMessageBytes = int(num("max-message-bytes"))
	cc.OffsetsPartitions = int32(num("offsets-partitions"))
	cc.GroupInitialRebalanceDelayMs = num("group-initial-rebalance-delay-ms")
	cc.ElectionTimeoutMs, cc.HeartbeatMs = num("election-timeout-ms"), num("heartbeat-ms")
	if err != nil {
		return cc, err
	}
	if cc.Peers, _, err = clusterNodes(values["cluster"]); err != nil {
		return cc, err
	}
	switch f := values["fsync"]; {
	case f == "always":
		cc.Fsync = core.FsyncAlways
	case f == "never":
		cc.Fsync = core.FsyncNever
	case strings.HasPrefix(f, "interval="):
		ms, perr := strconv.ParseInt(strings.TrimPrefix(f, "interval="), 10, 64)
		if perr != nil || ms <= 0 {
			return cc, fmt.Errorf("--fsync: bad interval in %q", f)
		}
		cc.Fsync, cc.FsyncIntervalMs = core.FsyncInterval, ms
	default:
		return cc, fmt.Errorf("--fsync: %q is not always, interval=<ms> or never", f)
	}
	advertise := values["advertise"]
	if advertise == "" {
		advertise = values["listen"]
		// In a cluster the address clients are told is this node's entry in the
		// shared list, so a node may listen on every interface without --advertise.
		for _, p := range cc.Peers {
			if p.ID == cc.NodeID {
				advertise = net.JoinHostPort(p.Host, strconv.Itoa(int(p.Port)))
			}
		}
	}
	host, portText, err := net.SplitHostPort(advertise)
	if err != nil {
		return cc, fmt.Errorf("--advertise: %v", err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || host == "" || port == 0 {
		return cc, fmt.Errorf("--advertise: %q must be host:port with a host clients can reach and a fixed port", advertise)
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		return cc, fmt.Errorf("--advertise: clients cannot connect to %s; when listening on every interface, set --advertise to an address they can reach", host)
	}
	cc.AdvertisedHost, cc.AdvertisedPort = host, int32(port)
	if len(cc.Peers) > 0 {
		// In a cluster the address clients are told is the one in the shared list.
		found := false
		for _, p := range cc.Peers {
			if p.ID == cc.NodeID {
				found = true
				if values["advertise"] != "" && (p.Host != host || p.Port != int32(port)) {
					return cc, fmt.Errorf("--advertise %s differs from this node's client address in --cluster (%s:%d)", advertise, p.Host, p.Port)
				}
				cc.AdvertisedHost, cc.AdvertisedPort = p.Host, p.Port
			}
		}
		if !found {
			return cc, fmt.Errorf("--cluster does not list this node (--node-id %d)", cc.NodeID)
		}
	}
	return cc, nil
}

func start(args []string) error {
	values, err := settings(args, os.LookupEnv)
	if err != nil {
		return err
	}
	values["hostname"], _ = os.Hostname()
	cc, err := coreConfig(values)
	if err != nil {
		return err
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(values["log-level"])); err != nil {
		return fmt.Errorf("--log-level: %v", err)
	}
	opts := &slog.HandlerOptions{Level: level}
	var handler slog.Handler = slog.NewTextHandler(os.Stderr, opts)
	switch values["log-format"] {
	case "json":
		handler = slog.NewJSONHandler(os.Stderr, opts)
	case "text":
	default:
		return fmt.Errorf("--log-format: %q is not text or json", values["log-format"])
	}
	logger := slog.New(handler).With("node", cc.NodeID)
	_, peerAddrs, _ := clusterNodes(values["cluster"])
	peerListen := values["peer-listen"]
	if peerListen == "" {
		peerListen = peerAddrs[cc.NodeID]
	}
	stopProfile := startProfile(logger)
	defer stopProfile()
	srv, err := server.Start(server.Config{Listen: values["listen"], DataDir: values["data"], Core: cc, Logger: logger,
		PeerListen: peerListen, PeerAddrs: peerAddrs, PeerBind: values["peer-bind"], AdminListen: values["admin"], Version: version})
	if err != nil {
		return err
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig
	return srv.Close()
}

// probe fetches url and succeeds only on a 200 answer.
func probe(url string) error {
	cl := http.Client{Timeout: 3 * time.Second}
	resp, err := cl.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s answered %s: %s", url, resp.Status, strings.TrimSpace(string(body)))
	}
	return nil
}

// startProfile writes a CPU profile when HEARTWOOD_CPUPROFILE names a file: for
// HEARTWOOD_CPUPROFILE_SECONDS seconds (default 30) from start-up, or until the
// broker stops. It is how the optimisation work of milestone 4 found its targets;
// a benchmark harness that kills the broker cannot rely on a clean shutdown to
// flush a profile, hence the timer.
func startProfile(logger *slog.Logger) (stop func()) {
	path := os.Getenv("HEARTWOOD_CPUPROFILE")
	if path == "" {
		return func() {}
	}
	f, err := os.Create(path)
	if err != nil {
		logger.Warn("cannot write the CPU profile", "error", err.Error())
		return func() {}
	}
	if err := pprof.StartCPUProfile(f); err != nil {
		f.Close()
		return func() {}
	}
	seconds, _ := strconv.Atoi(os.Getenv("HEARTWOOD_CPUPROFILE_SECONDS"))
	if seconds <= 0 {
		seconds = 30
	}
	var once sync.Once
	stop = func() {
		once.Do(func() {
			pprof.StopCPUProfile()
			f.Close()
			logger.Info("CPU profile written", "file", path)
		})
	}
	time.AfterFunc(time.Duration(seconds)*time.Second, stop)
	return stop
}
