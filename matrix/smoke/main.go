// Command hw-smoke is the real client behind the container jobs of gate G5: the
// three-node compose smoke test and the Kubernetes rolling-restart test. It uses
// franz-go, unmodified, and prints its verdict as one JSON line beginning with
// "REPORT " (and, with -report, writes it to a file), exiting 1 if any check
// failed. The same tool is run against three processes on the development
// machine (scripts/rolling-local.sh), so its logic has run before CI runs it.
//
//	hw-smoke smoke   -bootstrap a:9092,b:9092,c:9092 [-records 300]
//	    create a replicated topic, produce with acks=all (idempotent), consume
//	    everything in a consumer group, and check every record arrived exactly once.
//	hw-smoke rolling -bootstrap ... -admin http://a:9644,http://b:9644,...
//	    produce with acks=all (idempotent) and consume in a group while watching
//	    every broker's start time on its metrics endpoint; stop once every broker
//	    has restarted and the cluster is ready again, then check that no
//	    acknowledged record was lost or duplicated, with an independent read.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type report struct {
	Mode    string         `json:"mode"`
	Status  string         `json:"status"` // pass or fail
	Detail  string         `json:"detail,omitempty"`
	Started time.Time      `json:"started"`
	Seconds float64        `json:"seconds"`
	Facts   map[string]any `json:"facts"`
}

var (
	bootstrap  = flag.String("bootstrap", "127.0.0.1:9092", "comma-separated broker addresses")
	admins     = flag.String("admin", "", "comma-separated admin URLs of every broker (rolling)")
	topic      = flag.String("topic", "", "topic to use (default: a fresh name)")
	partitions = flag.Int("partitions", 3, "partitions of the topic")
	records    = flag.Int("records", 300, "records to produce (smoke)")
	maxRun     = flag.Duration("max-duration", 10*time.Minute, "give up on waiting for restarts after this long (rolling)")
	minRun     = flag.Duration("min-duration", 20*time.Second, "produce for at least this long (rolling)")
	settle     = flag.Duration("settle", 15*time.Second, "keep producing this long after the last restart (rolling)")
	ratePerSec = flag.Int("rate", 200, "records per second (rolling)")
	reportPath = flag.String("report", "", "also write the report to this file")
	maxGap     = flag.Duration("max-gap", 0, "fail if no record is acknowledged for longer than this (rolling; 0 means no bound)")
	timeline   = flag.Bool("timeline", true, "print a TIMELINE line every second while watching the brokers (rolling)")
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: hw-smoke smoke|rolling [flags]")
		os.Exit(2)
	}
	mode := os.Args[1]
	flag.CommandLine.Parse(os.Args[2:])
	rep := &report{Mode: mode, Started: time.Now().UTC(), Facts: map[string]any{}}
	if *topic == "" {
		*topic = fmt.Sprintf("hw-%s-%d", mode, time.Now().Unix())
	}
	rep.Facts["topic"], rep.Facts["bootstrap"] = *topic, *bootstrap
	var err error
	switch mode {
	case "smoke":
		err = smoke(rep)
	case "rolling":
		err = rolling(rep)
	default:
		err = fmt.Errorf("unknown mode %q", mode)
	}
	rep.Seconds = time.Since(rep.Started).Seconds()
	rep.Status = "pass"
	if err != nil {
		rep.Status, rep.Detail = "fail", err.Error()
	}
	out, _ := json.Marshal(rep)
	fmt.Println("REPORT " + string(out))
	if *reportPath != "" {
		pretty, _ := json.MarshalIndent(rep, "", "  ")
		if werr := os.WriteFile(*reportPath, append(pretty, '\n'), 0o644); werr != nil {
			fmt.Fprintln(os.Stderr, "writing the report:", werr)
		}
	}
	if err != nil {
		os.Exit(1)
	}
}

func logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "%s hw-smoke: %s\n", time.Now().UTC().Format("15:04:05.000"), fmt.Sprintf(format, args...))
}

func newClient(opts ...kgo.Opt) (*kgo.Client, error) {
	base := []kgo.Opt{kgo.SeedBrokers(strings.Split(*bootstrap, ",")...), kgo.ClientID("hw-smoke")}
	return kgo.NewClient(append(base, opts...)...)
}

// createTopic creates the topic, retrying while the cluster is still electing.
func createTopic(ctx context.Context) error {
	cl, err := newClient()
	if err != nil {
		return err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	var last error
	for attempt := 0; attempt < 60; attempt++ {
		r, err := adm.CreateTopic(ctx, int32(*partitions), -1, nil, *topic)
		if err == nil && (r.Err == nil || strings.Contains(r.Err.Error(), "TOPIC_ALREADY_EXISTS")) {
			// Wait until every partition has a leader that answers an offset lookup.
			for wait := 0; wait < 60; wait++ {
				ends, err := adm.ListEndOffsets(ctx, *topic)
				ok := err == nil
				if ok {
					n := 0
					ends.Each(func(o kadm.ListedOffset) {
						if o.Err == nil {
							n++
						}
					})
					ok = n == *partitions
				}
				if ok {
					return nil
				}
				time.Sleep(500 * time.Millisecond)
			}
			return fmt.Errorf("topic %s was created but its partitions never all answered", *topic)
		}
		last = err
		if last == nil {
			last = r.Err
		}
		logf("creating the topic: %v (retrying)", last)
		time.Sleep(time.Second)
	}
	return fmt.Errorf("creating topic %s: %v", *topic, last)
}

func key(i int) string { return "k-" + strconv.Itoa(i) }

func parseKey(k []byte) (int, bool) {
	s, ok := strings.CutPrefix(string(k), "k-")
	if !ok {
		return 0, false
	}
	n, err := strconv.Atoi(s)
	return n, err == nil
}

// readAll reads every partition of the topic from the start up to its end offset
// at the time of asking, with a client of its own (no group), and counts each key.
func readAll(ctx context.Context) (map[int]int, int, error) {
	cl, err := newClient()
	if err != nil {
		return nil, 0, err
	}
	defer cl.Close()
	ends, err := kadm.NewClient(cl).ListEndOffsets(ctx, *topic)
	if err != nil {
		return nil, 0, err
	}
	want := map[int32]int64{}
	var lerr error
	ends.Each(func(o kadm.ListedOffset) {
		if o.Err != nil {
			lerr = o.Err
		}
		want[o.Partition] = o.Offset
	})
	if lerr != nil {
		return nil, 0, lerr
	}
	assign := map[string]map[int32]kgo.Offset{*topic: {}}
	for p := range want {
		assign[*topic][p] = kgo.NewOffset().AtStart()
	}
	rd, err := newClient(kgo.ConsumePartitions(assign))
	if err != nil {
		return nil, 0, err
	}
	defer rd.Close()
	counts := map[int]int{}
	total, strangers := 0, 0
	reached := map[int32]bool{}
	for p, end := range want {
		if end == 0 {
			reached[p] = true
		}
	}
	rctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for len(reached) < len(want) {
		fs := rd.PollFetches(rctx)
		if rctx.Err() != nil {
			return nil, 0, fmt.Errorf("the independent read did not reach the end of every partition: %v", rctx.Err())
		}
		fs.EachError(func(_ string, p int32, err error) { logf("independent read, partition %d: %v", p, err) })
		fs.EachRecord(func(r *kgo.Record) {
			if r.Offset >= want[r.Partition] {
				return
			}
			total++
			if n, ok := parseKey(r.Key); ok {
				counts[n]++
			} else {
				strangers++
			}
			if r.Offset+1 >= want[r.Partition] {
				reached[r.Partition] = true
			}
		})
	}
	if strangers > 0 {
		return counts, total, fmt.Errorf("%d records in the topic were not written by this test", strangers)
	}
	return counts, total, nil
}

// ---------------------------------------------------------------- smoke

func smoke(rep *report) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if err := createTopic(ctx); err != nil {
		return err
	}
	producer, err := newClient(kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(60*time.Second))
	if err != nil {
		return err
	}
	defer producer.Close()
	for i := 0; i < *records; i++ {
		r := &kgo.Record{Topic: *topic, Partition: int32(i % *partitions), Key: []byte(key(i)), Value: []byte(fmt.Sprintf("smoke record %d", i))}
		if err := producer.ProduceSync(ctx, r).FirstErr(); err != nil {
			return fmt.Errorf("record %d was not acknowledged: %v", i, err)
		}
	}
	rep.Facts["records_acknowledged"] = *records
	logf("%d records acknowledged with acks=all", *records)

	group := "g-" + *topic
	consumer, err := newClient(kgo.ConsumerGroup(group), kgo.ConsumeTopics(*topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		return err
	}
	defer consumer.Close()
	seen := map[int]int{}
	got := 0
	for got < *records && ctx.Err() == nil {
		pctx, c2 := context.WithTimeout(ctx, 5*time.Second)
		fs := consumer.PollFetches(pctx)
		c2()
		fs.EachRecord(func(r *kgo.Record) {
			if n, ok := parseKey(r.Key); ok {
				seen[n]++
				got++
			}
		})
	}
	if err := consumer.CommitUncommittedOffsets(ctx); err != nil {
		return fmt.Errorf("committing the group's offsets: %v", err)
	}
	missing, dup := 0, 0
	for i := 0; i < *records; i++ {
		if seen[i] == 0 {
			missing++
		}
		if seen[i] > 1 {
			dup++
		}
	}
	rep.Facts["records_consumed_by_group"], rep.Facts["missing"], rep.Facts["duplicates"] = got, missing, dup
	if missing > 0 || dup > 0 {
		return fmt.Errorf("the group consumed %d records: %d missing, %d duplicated", got, missing, dup)
	}
	// The group's committed offsets as an admin client sees them.
	adm := kadm.NewClient(consumer)
	offs, err := adm.FetchOffsets(ctx, group)
	if err != nil {
		return fmt.Errorf("fetching the group's offsets: %v", err)
	}
	committed := int64(0)
	offs.Each(func(o kadm.OffsetResponse) { committed += o.At })
	rep.Facts["committed_offsets_sum"] = committed
	if committed != int64(*records) {
		return fmt.Errorf("the group's committed offsets add up to %d, want %d", committed, *records)
	}
	logf("the group consumed all %d records once and committed them", *records)
	return nil
}

// ---------------------------------------------------------------- rolling

type brokerState struct {
	URL        string    `json:"url"`
	StartTimes []float64 `json:"start_times_seen"`
	Restarted  bool      `json:"restarted"`
	Ready      bool      `json:"ready_at_end"`
	DownPolls  int       `json:"polls_unreachable"`
}

// startTime reads heartwood_start_time_seconds from a broker's metrics.
func startTime(ctx context.Context, url string) (float64, error) {
	req, _ := http.NewRequestWithContext(ctx, "GET", url+"/metrics", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), "heartwood_start_time_seconds "); ok {
			return strconv.ParseFloat(v, 64)
		}
	}
	return 0, fmt.Errorf("%s/metrics has no heartwood_start_time_seconds", url)
}

func ready(ctx context.Context, url string) bool {
	ok, _ := readyWhy(ctx, url)
	return ok
}

// readyWhy asks a broker's /readyz and returns its verdict with the reason it gave.
func readyWhy(ctx context.Context, url string) (bool, string) {
	req, _ := http.NewRequestWithContext(ctx, "GET", url+"/readyz", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false, "unreachable: " + err.Error()
	}
	defer resp.Body.Close()
	var body struct {
		Reason string `json:"reason"`
	}
	json.NewDecoder(resp.Body).Decode(&body)
	return resp.StatusCode == 200, body.Reason
}

// lookup resolves the host of an admin URL the way the brokers resolve each other:
// through the cluster's DNS, with Go's resolver, which keeps no cache of its own.
func lookup(ctx context.Context, admin string) []string {
	u, err := url.Parse(admin)
	if err != nil {
		return []string{"bad url"}
	}
	lctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	ips, err := net.DefaultResolver.LookupHost(lctx, u.Hostname())
	if err != nil {
		return []string{"error: " + err.Error()}
	}
	sort.Strings(ips)
	return ips
}

// timelineBroker is one broker in one TIMELINE line.
type timelineBroker struct {
	Host   string   `json:"host"`
	Up     bool     `json:"metrics_ok"`
	Ready  bool     `json:"ready"`
	Reason string   `json:"reason"`
	DNS    []string `json:"dns"`
}

func rolling(rep *report) error {
	if *admins == "" {
		return fmt.Errorf("rolling needs -admin with every broker's admin URL")
	}
	http.DefaultClient.Timeout = 2 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), *maxRun+5*time.Minute)
	defer cancel()
	var brokers []*brokerState
	for _, u := range strings.Split(*admins, ",") {
		brokers = append(brokers, &brokerState{URL: strings.TrimRight(u, "/")})
	}
	rep.Facts["brokers"] = brokers
	// Every broker must be up and ready before anything starts.
	for _, b := range brokers {
		deadline := time.Now().Add(3 * time.Minute)
		for !ready(ctx, b.URL) {
			if time.Now().After(deadline) {
				return fmt.Errorf("%s never became ready", b.URL)
			}
			time.Sleep(time.Second)
		}
		st, err := startTime(ctx, b.URL)
		if err != nil {
			return err
		}
		b.StartTimes = []float64{st}
	}
	if err := createTopic(ctx); err != nil {
		return err
	}
	producer, err := newClient(kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.RecordDeliveryTimeout(90*time.Second), kgo.ProduceRequestTimeout(10*time.Second))
	if err != nil {
		return err
	}
	defer producer.Close()
	group := "g-" + *topic
	consumer, err := newClient(kgo.ConsumerGroup(group), kgo.ConsumeTopics(*topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.SessionTimeout(15*time.Second), kgo.HeartbeatInterval(time.Second))
	if err != nil {
		return err
	}
	defer consumer.Close()

	var mu sync.Mutex
	acked := map[int]time.Time{}
	unknown := 0
	consumed := map[int]bool{}
	var consumedAt []time.Time // when each record was first consumed, for the time series
	sent := 0
	began := time.Now()
	stopProduce := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var inflight sync.WaitGroup
		tick := time.NewTicker(time.Second / time.Duration(max(*ratePerSec, 1)))
		defer tick.Stop()
		for i := 0; ; i++ {
			select {
			case <-stopProduce:
				inflight.Wait()
				return
			case <-tick.C:
			}
			mu.Lock()
			sent = i + 1
			mu.Unlock()
			inflight.Add(1)
			producer.Produce(ctx, &kgo.Record{Topic: *topic, Partition: int32(i % *partitions), Key: []byte(key(i)),
				Value: []byte(fmt.Sprintf("rolling record %d", i))}, func(_ *kgo.Record, err error) {
				mu.Lock()
				if err == nil {
					acked[i] = time.Now()
				} else {
					unknown++
				}
				mu.Unlock()
				inflight.Done()
			})
		}
	}()
	stopConsume := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopConsume:
				return
			default:
			}
			pctx, c2 := context.WithTimeout(ctx, time.Second)
			fs := consumer.PollFetches(pctx)
			c2()
			fs.EachRecord(func(r *kgo.Record) {
				if n, ok := parseKey(r.Key); ok {
					mu.Lock()
					if !consumed[n] {
						consumed[n] = true
						consumedAt = append(consumedAt, time.Now())
					}
					mu.Unlock()
				}
			})
		}
	}()
	logf("producing to %s and consuming in group %s; waiting for every broker to restart", *topic, group)

	// Watch the brokers until each has restarted and all are ready again.
	var lastRestart time.Time
	var watchErr error
	for {
		time.Sleep(time.Second)
		allRestarted, allReady := true, true
		var line []timelineBroker
		for _, b := range brokers {
			st, err := startTime(ctx, b.URL)
			tb := timelineBroker{Host: b.URL, Up: err == nil}
			if err != nil {
				b.DownPolls++
				allReady = false
				tb.Reason = "metrics: " + err.Error()
			} else if st != b.StartTimes[len(b.StartTimes)-1] {
				b.StartTimes = append(b.StartTimes, st)
				b.Restarted = true
				lastRestart = time.Now()
				logf("%s restarted", b.URL)
			}
			allRestarted = allRestarted && b.Restarted
			if err == nil {
				tb.Ready, tb.Reason = readyWhy(ctx, b.URL)
				if !tb.Ready {
					allReady = false
				}
			}
			if *timeline {
				tb.DNS = lookup(ctx, b.URL)
			}
			line = append(line, tb)
		}
		if *timeline {
			mu.Lock()
			nAcked, nConsumed, nSent := len(acked), len(consumedAt), sent
			mu.Unlock()
			out, _ := json.Marshal(map[string]any{"t": time.Now().UTC().Format(time.RFC3339Nano),
				"ms": time.Since(began).Milliseconds(), "sent": nSent, "acked": nAcked, "consumed": nConsumed, "brokers": line})
			fmt.Println("TIMELINE " + string(out))
		}
		if allRestarted && allReady && time.Since(lastRestart) >= *settle && time.Since(began) >= *minRun {
			break
		}
		if time.Since(began) > *maxRun {
			watchErr = fmt.Errorf("after %s not every broker had restarted and become ready", *maxRun)
			break
		}
	}
	stoppedAt := time.Now()
	close(stopProduce)
	// Let the group catch up with everything acknowledged.
	deadline := time.Now().Add(2 * time.Minute)
	for time.Now().Before(deadline) {
		mu.Lock()
		missing := 0
		for i := range acked {
			if !consumed[i] {
				missing++
			}
		}
		done := missing == 0 && len(acked)+unknown >= sent
		mu.Unlock()
		if done {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	close(stopConsume)
	wg.Wait()
	for _, b := range brokers {
		b.Ready = ready(ctx, b.URL)
	}

	counts, total, rerr := readAll(ctx)
	mu.Lock()
	defer mu.Unlock()
	lost, notConsumed := 0, 0
	var ackTimes []time.Time
	for i, at := range acked {
		if counts[i] == 0 {
			lost++
		}
		if !consumed[i] {
			notConsumed++
		}
		ackTimes = append(ackTimes, at)
	}
	duplicates := 0
	for _, n := range counts {
		if n > 1 {
			duplicates += n - 1
		}
	}
	// How acknowledgements were spread over the run, in 10-second buckets, so the
	// report shows production carried on through the restarts. The longest gap is
	// measured over the acknowledgement times plus the moment production stopped, so
	// acknowledgements that stop and never resume before the end still count as a gap.
	sort.Slice(ackTimes, func(i, j int) bool { return ackTimes[i].Before(ackTimes[j]) })
	buckets := per10s(began, ackTimes)
	points := append(append([]time.Time{}, ackTimes...), stoppedAt)
	sort.Slice(points, func(i, j int) bool { return points[i].Before(points[j]) })
	longestGap := time.Duration(0)
	var gapFrom, gapTo time.Time
	for i := 1; i < len(points); i++ {
		if g := points[i].Sub(points[i-1]); g > longestGap {
			longestGap, gapFrom, gapTo = g, points[i-1], points[i]
		}
	}
	f := rep.Facts
	f["records_sent"], f["records_acknowledged"], f["sends_with_unknown_outcome"] = sent, len(acked), unknown
	f["acknowledged_records_lost"], f["duplicates"], f["records_in_topic"] = lost, duplicates, total
	f["acknowledged_records_not_consumed_by_group"] = notConsumed
	f["acks_per_10s"], f["longest_gap_between_acks_ms"] = buckets, longestGap.Milliseconds()
	f["consumed_per_10s"] = per10s(began, consumedAt)
	if longestGap > 0 {
		f["longest_gap_from"], f["longest_gap_to"] = gapFrom.UTC().Format(time.RFC3339Nano), gapTo.UTC().Format(time.RFC3339Nano)
	}
	f["max_gap_ms"] = maxGap.Milliseconds()
	f["produce_seconds"] = stoppedAt.Sub(began).Seconds()
	switch {
	case watchErr != nil:
		return watchErr
	case rerr != nil:
		return rerr
	case len(acked) == 0:
		return fmt.Errorf("nothing was acknowledged")
	case lost > 0 || duplicates > 0:
		return fmt.Errorf("%d acknowledged records lost, %d duplicates", lost, duplicates)
	case notConsumed > 0:
		return fmt.Errorf("the group never consumed %d acknowledged records", notConsumed)
	case *maxGap > 0 && longestGap > *maxGap:
		return fmt.Errorf("no record was acknowledged for %d ms, longer than the bound of %d ms", longestGap.Milliseconds(), maxGap.Milliseconds())
	}
	for _, b := range brokers {
		if !b.Ready {
			return fmt.Errorf("%s is not ready at the end", b.URL)
		}
	}
	logf("%d acknowledged, 0 lost, 0 duplicates, %d with unknown outcome; every broker restarted", len(acked), unknown)
	return nil
}

// per10s counts times in 10-second buckets from began.
func per10s(began time.Time, times []time.Time) []int {
	var buckets []int
	for _, at := range times {
		b := max(int(at.Sub(began)/(10*time.Second)), 0)
		for len(buckets) <= b {
			buckets = append(buckets, 0)
		}
		buckets[b]++
	}
	return buckets
}
