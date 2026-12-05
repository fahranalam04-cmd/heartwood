// Command hw-matrix runs the G1 client matrix (matrix/matrix.json): every cell is a
// scripted test of one unmodified client doing one operation, run against real
// Apache Kafka (the oracle that proves the test) and against Heartwood.
//
//	hw-matrix -target kafka      run the Kafka leg
//	hw-matrix -target heartwood  run the Heartwood leg
//	hw-matrix -summary           print the merged summary and write reports/MATRIX.md
//
// Results accumulate in reports/matrix.json, one leg at a time.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"
)

type matrixDef struct {
	Clients []struct {
		ID, Name, Version, Runtime string
	} `json:"clients"`
	Operations []struct {
		ID        string `json:"id"`
		Milestone int    `json:"milestone"`
		KafkaLeg  string `json:"kafka_leg"`
		Check     string `json:"check"`
	} `json:"operations"`
	NotApplicable []struct{ Client, Operation, Reason string } `json:"not_applicable"`
	Overrides     []struct {
		Client, Operation, Reason string
		Milestone                 int
	} `json:"overrides"`
}

func (m *matrixDef) notApplicable(client, op string) (string, bool) {
	for _, n := range m.NotApplicable {
		if n.Client == client && n.Operation == op {
			return n.Reason, true
		}
	}
	return "", false
}

func (m *matrixDef) milestone(client, op string) int {
	for _, o := range m.Overrides {
		if o.Client == client && o.Operation == op {
			return o.Milestone
		}
	}
	for _, o := range m.Operations {
		if o.ID == op {
			return o.Milestone
		}
	}
	return 99
}

type cellResult struct {
	Status  string  `json:"status"` // pass or fail
	Detail  string  `json:"detail,omitempty"`
	Seconds float64 `json:"seconds"`
}

type legReport struct {
	Meta             map[string]any              `json:"meta"`
	Cells            map[string]cellResult       `json:"cells"`
	ObservedVersions map[string]map[string][]int `json:"observed_request_versions,omitempty"`
	Extras           map[string]any              `json:"extras,omitempty"`
}

type report struct {
	// ci is the report of a Linux CI run (reports/matrix-ci.json, fetched from the
	// workflow's artifact), if one has been committed. It is the only evidence for
	// the Kafka leg of operations that cannot run against Kafka on Windows.
	ci         *report
	CIEvidence map[string]any `json:"linux_ci_evidence,omitempty"`

	About   string                `json:"about"`
	Legs    map[string]*legReport `json:"legs"`
	Summary map[string]any        `json:"summary"`
	Cells   map[string]string     `json:"cells"`
}

// currentMilestone is the milestone whose cells are run by default.
const currentMilestone = 3

// clusterOperation is the one operation that needs three brokers; it runs in the
// cluster leg (hw-matrix -cluster), never against the single broker.
const clusterOperation = "failover-produce"

func findRepo() string {
	dir, _ := os.Getwd()
	for {
		if _, err := os.Stat(filepath.Join(dir, "matrix", "matrix.json")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			fatal("run hw-matrix from inside the heartwood repository")
		}
		dir = parent
	}
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "hw-matrix: "+format+"\n", args...)
	os.Exit(2)
}

func main() {
	target := flag.String("target", "", "kafka or heartwood")
	clientsFlag := flag.String("clients", "", "comma-separated client ids (default: all)")
	opsFlag := flag.String("ops", "", "comma-separated operation ids (default: all up to -milestone)")
	milestone := flag.Int("milestone", currentMilestone, "run cells whose milestone is at most this")
	capture := flag.String("capture", "", "Kafka leg only: write captured frames to this directory")
	small := flag.Bool("small", false, "use the small workload (for capture runs)")
	reportPath := flag.String("report", "", "report file (default reports/matrix.json; none to skip)")
	summaryOnly := flag.Bool("summary", false, "recompute the summary from the report and write reports/MATRIX.md")
	keep := flag.Bool("keep", false, "keep the run directory (broker logs and data)")
	controls := flag.Bool("controls", false, "also run the harness's extra checks: the negative control of the idempotence checker, and connected clients riding through a broker restart")
	sweep := flag.Bool("sweep", false, "also run the version sweep: franz-go pinned to each version of the main APIs that Heartwood advertises")
	dumpLog := flag.Bool("dump-log", false, "heartwood leg: afterwards, have Kafka's kafka-dump-log verify segment and index files Heartwood wrote")
	unsafeKafka := flag.Bool("unsafe-kafka-ops", false, "on Windows, also run against Kafka the operations marked ci-linux (they may shut Kafka down)")
	bin := flag.String("heartwood-bin", "", "heartwood binary (default: build ./cmd/heartwood)")
	clusterMode := flag.Bool("cluster", false, "start three nodes of -target instead of one and run the failover cells")
	chaosKills := flag.Int("chaos", 0, "heartwood only: start three nodes and run the chaos test with this many hard kills")
	chaosPartitions := flag.Int("chaos-partitions", 0, "heartwood only, Linux with passwordless sudo: the chaos test also cuts a node off from the others this many times, with iptables")
	benchMode := flag.Bool("bench", false, "run the head-to-head of gate G4 (Kafka's perf tools against Kafka and against Heartwood) instead of the matrix")
	benchRuns := flag.Int("bench-runs", 5, "bench: runs per contender")
	benchRecords := flag.Int("bench-records", 500000, "bench: records per producer and consumer test")
	benchOnly := flag.String("bench-only", "", "bench: comma-separated contenders (kafka, heartwood, heartwood_fsync); default all")
	benchBefore := flag.String("bench-before", "", "bench: an older heartwood binary to interleave as contenders \"before\" and \"before_fsync\" (for measuring one change)")
	flag.BoolVar(&benchProduceOnly, "bench-produce-only", false, "bench: only start-up, memory and the producer tests")
	benchQuiet := flag.Float64("bench-quiet-load", 15, "bench: wait (a few minutes at most) for total CPU load to be at or below this before each session")
	flag.Float64Var(&benchBudgetMinutes, "bench-budget-minutes", 0, "bench: stop (exit 4, report incomplete) rather than start a session that would end after this many minutes, and rather than wait for a quiet machine; for a machine where the benchmark holds a lock others are waiting for")
	flag.Float64Var(&benchAcceptLoad, "bench-accept-load", 0, "bench, with -bench-budget-minutes: start a session at up to this CPU load (default: -bench-quiet-load)")
	flag.BoolVar(&benchResume, "bench-resume", false, "bench: keep the sessions already in the report and run the missing ones")
	loadOnly := flag.Int("cpu-load", 0, "print the machine's total CPU load in per cent, averaged over this many seconds, and exit")
	flag.Parse()
	if *loadOnly > 0 {
		fmt.Printf("%.0f\n", cpuLoad(*loadOnly))
		return
	}

	repo := findRepo()
	data := os.Getenv("HEARTWOOD_DATA")
	if data == "" {
		data = filepath.Join(repo, ".data")
	}
	var def matrixDef
	raw, err := os.ReadFile(filepath.Join(repo, "matrix", "matrix.json"))
	if err != nil {
		fatal("%v", err)
	}
	if err := json.Unmarshal(raw, &def); err != nil {
		fatal("matrix.json: %v", err)
	}
	if *reportPath == "" {
		*reportPath = filepath.Join(repo, "reports", "matrix.json")
	}
	rep := loadReport(*reportPath)
	if *summaryOnly {
		summarize(&def, rep)
		saveReport(*reportPath, rep)
		md := filepath.Join(filepath.Dir(*reportPath), "MATRIX.md")
		os.WriteFile(md, []byte(markdown(&def, rep)), 0o644)
		if *reportPath == filepath.Join(repo, "reports", "matrix.json") {
			out, _ := json.MarshalIndent(skipList(&def, rep), "", "  ")
			os.WriteFile(filepath.Join(repo, "conformance", "skips.json"), append(out, 10), 0o644)
		}
		fmt.Println(markdown(&def, rep))
		for _, o := range def.Operations {
			if o.KafkaLeg != "ci-linux" {
				continue
			}
			for _, c := range def.Clients {
				id := c.ID + "/" + o.ID
				k, h := "not run", "not run"
				if l := rep.Legs["kafka"]; l != nil && l.Cells[id].Status != "" {
					k = l.Cells[id].Status
				}
				if l := rep.Legs["heartwood"]; l != nil && l.Cells[id].Status != "" {
					h = l.Cells[id].Status
				}
				fmt.Println(fmt.Sprintf("ci-linux operation %-40s kafka leg: %-8s heartwood leg: %-8s => %s", id, k, h, rep.Cells[id]))
			}
		}
		printSummary(rep)
		if n, _ := rep.Summary["failed"].(int); n > 0 {
			os.Exit(1)
		}
		if n, _ := rep.Summary["invalid_fails_on_kafka"].(int); n > 0 {
			os.Exit(1)
		}
		return
	}
	if !*benchMode && *target != "kafka" && *target != "heartwood" {
		fatal("-target must be kafka or heartwood")
	}

	want := func(list, id string) bool {
		if list == "" {
			return true
		}
		for _, x := range strings.Split(list, ",") {
			if strings.TrimSpace(x) == id {
				return true
			}
		}
		return false
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	runID := time.Now().UTC().Format("0102150405")
	runDir := filepath.Join(data, "runs", runID+"-"+*target)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		fatal("%v", err)
	}

	if *bin == "" && (*target == "heartwood" || *sweep || *benchMode) {
		// Built even for the Kafka leg of the sweep: the binary is asked which
		// versions it serves, so both legs sweep the same ranges.
		*bin = filepath.Join(data, "bin", exeName("heartwood"))
		build := exec.Command("go", "build", "-o", *bin, "./cmd/heartwood")
		build.Dir = repo
		if out, berr := build.CombinedOutput(); berr != nil {
			fatal("build heartwood: %v: %s", berr, out)
		}
	}
	if *benchMode {
		path := *reportPath
		if path == filepath.Join(repo, "reports", "matrix.json") {
			path = filepath.Join(repo, "reports", "bench.json")
		}
		code := bench(ctx, repo, data, *bin, *benchBefore, path, *benchRuns, *benchRecords, *benchOnly, *benchQuiet)
		stop()
		os.Exit(code)
	}
	if *clusterMode || *chaosKills > 0 || *chaosPartitions > 0 {
		code := clusterLeg(ctx, *target, data, runDir, *bin, repo, &def, rep, *reportPath, runID, *clientsFlag, *chaosKills, *chaosPartitions, *keep, want)
		stop()
		os.Exit(code)
	}
	var rec *recorder
	var b *broker
	switch *target {
	case "kafka":
		rec = newRecorder()
		if *capture != "" {
			rec.load(*capture)
		}
		b, err = startKafka(ctx, data, runDir, rec)
	case "heartwood":
		rec = newRecorder() // used for the version sweep and fault counts; never written as fixtures
		b, err = startHeartwood(ctx, *bin, runDir, rec)
	}
	if err != nil {
		fatal("%v", err)
	}
	stopped := false
	shutdown := func() {
		if !stopped {
			stopped = true
			b.stop()
			if !*keep {
				// On Windows a just-killed process can hold its files a moment longer.
				for i := 0; i < 20 && os.RemoveAll(runDir) != nil; i++ {
					time.Sleep(250 * time.Millisecond)
				}
			}
		}
	}
	defer shutdown()
	r := ref{addr: b.refAddr}
	if err := r.ready(ctx); err != nil {
		shutdown()
		fatal("%v", err)
	}

	clients := buildClients(repo, data)
	leg := rep.Legs[*target]
	if leg == nil {
		leg = &legReport{Cells: map[string]cellResult{}}
		rep.Legs[*target] = leg
	}
	leg.Meta = meta(repo, *target)
	sz := fullSizes
	if *small {
		sz = smallSizes
	}
	ran, failed := 0, 0
	for _, cdef := range def.Clients {
		if !want(*clientsFlag, cdef.ID) {
			continue
		}
		for _, odef := range def.Operations {
			if !want(*opsFlag, odef.ID) || ctx.Err() != nil {
				continue
			}
			if _, na := def.notApplicable(cdef.ID, odef.ID); na {
				continue
			}
			if odef.ID == clusterOperation {
				continue
			}
			if *opsFlag == "" && def.milestone(cdef.ID, odef.ID) > *milestone {
				continue
			}
			if *target == "kafka" && odef.KafkaLeg == "ci-linux" && runtime.GOOS == "windows" && !*unsafeKafka {
				continue // see matrix.json: this would shut real Kafka down on Windows
			}
			if !b.alive() {
				shutdown()
				saveIfWanted(*reportPath, &def, rep)
				fatal("the %s broker process exited during the run; see its log with -keep", *target)
			}
			rec.label(cdef.ID, odef.ID)
			c := &cell{ctx: ctx, b: b, ref: r, cl: clients[cdef.ID], clientID: cdef.ID, op: odef.ID, runID: runID, sz: sz}
			start := time.Now()
			brokerLog := filepath.Join(runDir, "kafka-logs", "server.log")
			mark := fileSize(brokerLog)
			err := runCell(c)
			rec.label("", "")
			res := cellResult{Status: "pass", Seconds: float64(time.Since(start).Milliseconds()) / 1000}
			if err != nil {
				res.Status, res.Detail = "fail", err.Error()
				if *target == "kafka" {
					// A cell that fails against the oracle is a flaw in the test. What
					// Kafka itself logged while the cell ran is the first evidence of
					// which flaw, and a CI runner is gone by the time anyone asks.
					if said := brokerSaid(brokerLog, mark); said != "" {
						res.Detail += " | Kafka's log during this cell: " + said
					}
				}
				failed++
			}
			ran++
			leg.Cells[cdef.ID+"/"+odef.ID] = res
			fmt.Printf("%-9s %-24s %-22s %-4s %5.1fs  %s\n", *target, cdef.ID, odef.ID, res.Status, res.Seconds, res.Detail)
		}
	}
	if *controls && ctx.Err() == nil && b.alive() {
		// The idempotent-produce checker must be able to fail: the same faults with
		// idempotence switched off have to leave duplicates in the log, on Kafka as
		// on Heartwood.
		c := &cell{ctx: ctx, b: b, ref: r, cl: clients["franz-go"], clientID: "franz-go", op: "idempotent-control", runID: runID, sz: sz, noIdempotence: true}
		err := cellIdempotentProduce(c)
		res := map[string]any{"status": "fail", "detail": "with idempotence off and produce responses dropped, the exactly-once check still passed: it is blind",
			"what": "franz-go with idempotence disabled, same dropped responses: the checker must report a duplicate"}
		if err != nil && strings.Contains(err.Error(), "in the log twice") {
			res["status"], res["detail"] = "pass", "checker reported: "+err.Error()
		} else if err != nil {
			res["detail"] = "unexpected failure: " + err.Error()
		}
		if res["status"] != "pass" {
			failed++
		}
		if leg.Extras == nil {
			leg.Extras = map[string]any{}
		}
		leg.Extras["idempotence-negative-control"] = res
		fmt.Println(fmt.Sprintf("%-9s %-24s %-22s %v  %v", *target, "(negative control)", "idempotence off", res["status"], res["detail"]))
	}
	if *controls && ctx.Err() == nil && b.alive() {
		res := restartCheck(ctx, b, r, runID)
		if res["status"] != "pass" {
			failed++
		}
		if leg.Extras == nil {
			leg.Extras = map[string]any{}
		}
		leg.Extras["restart-under-clients"] = res
		detail := res["detail"]
		if detail == nil {
			detail = fmt.Sprintf("%v records", res["records"])
		}
		fmt.Println(fmt.Sprintf("%-9s %-24s %-22s %v  %v", *target, "(restart check)", "clients stay connected", res["status"], detail))
	}
	if *sweep && ctx.Err() == nil {
		ranges, serr := servedRanges(*bin)
		res := map[string]any{"status": "fail", "failures": []string{fmt.Sprint(serr)}}
		if serr == nil {
			res = versionSweep(ctx, b, r, rec, ranges, runID)
		}
		if res["status"] != "pass" {
			failed++
		}
		if leg.Extras == nil {
			leg.Extras = map[string]any{}
		}
		leg.Extras["version-sweep"] = res
		fmt.Printf("%-9s %-24s %-22s %v  %v of %v (API, version) pairs\n", *target, "(version sweep)", "all", res["status"], res["api_versions_passed"], res["api_versions_total"])
	}
	if *dumpLog && *target == "heartwood" && ctx.Err() == nil {
		res, derr := dumpLogCheck(ctx, b, r, data, runDir, runID)
		if derr != nil {
			res = map[string]any{"status": "fail", "detail": derr.Error()}
			failed++
		}
		if leg.Extras == nil {
			leg.Extras = map[string]any{}
		}
		leg.Extras["kafka-dump-log"] = res
		detail := res["detail"]
		if detail == nil {
			detail = fmt.Sprintf("%v segments, %v batches, %v records, %v index files", res["segments"], res["batches"], res["records"], res["index_files_verified"])
		}
		fmt.Printf("%-9s %-24s %-22s %v  %v\n", *target, "(storage format)", "kafka-dump-log", res["status"], detail)
	}
	if rec != nil && *target == "kafka" {
		if *capture != "" {
			if _, err := rec.write(*capture); err != nil {
				fmt.Fprintln(os.Stderr, "capture:", err)
			}
		}
		if table, err := rec.write(filepath.Join(runDir, "captures")); err == nil {
			if leg.ObservedVersions == nil {
				leg.ObservedVersions = map[string]map[string][]int{}
			}
			for client, keys := range table {
				if leg.ObservedVersions[client] == nil {
					leg.ObservedVersions[client] = map[string][]int{}
				}
				for k, vs := range keys {
					leg.ObservedVersions[client][k] = mergeInts(leg.ObservedVersions[client][k], vs)
				}
			}
		}
	}
	shutdown()
	summarize(&def, rep)
	if *reportPath != "none" {
		saveReport(*reportPath, rep)
	}
	fmt.Printf("%s leg: ran %d cells, %d failed\n", *target, ran, failed)
	if failed > 0 {
		os.Exit(1)
	}
	if ran == 0 && !*controls && !*sweep && !*dumpLog {
		// A leg that ran nothing and checked nothing must not look like a pass.
		fatal("the %s leg ran no cell: -clients and -ops selected nothing that applies", *target)
	}
}

func saveIfWanted(path string, def *matrixDef, rep *report) {
	summarize(def, rep)
	if path != "none" {
		saveReport(path, rep)
	}
}

func mergeInts(a, b []int) []int {
	set := map[int]bool{}
	for _, x := range append(append([]int{}, a...), b...) {
		set[x] = true
	}
	var out []int
	for x := range set {
		out = append(out, x)
	}
	sort.Ints(out)
	return out
}

func loadReport(path string) *report {
	rep := &report{Legs: map[string]*legReport{}}
	if raw, err := os.ReadFile(path); err == nil {
		json.Unmarshal(raw, rep)
	}
	if rep.Legs == nil {
		rep.Legs = map[string]*legReport{}
	}
	if filepath.Base(path) == "matrix.json" {
		if raw, err := os.ReadFile(filepath.Join(filepath.Dir(path), "matrix-ci.json")); err == nil {
			ci := &report{}
			if json.Unmarshal(raw, ci) == nil && ci.Legs["kafka"] != nil && ci.Legs["heartwood"] != nil {
				rep.ci = ci
				rep.CIEvidence = map[string]any{
					"file":      "reports/matrix-ci.json",
					"kafka":     ci.Legs["kafka"].Meta,
					"what":      "the same matrix run by the CI workflow on Linux; used only for the Kafka leg of operations marked ci-linux",
					"heartwood": ci.Legs["heartwood"].Meta,
				}
			}
		}
	}
	rep.About = "Gate G1 client matrix. Written by matrix/runner (hw-matrix); do not edit. A cell passes only if the same test passed against real Apache Kafka and against Heartwood."
	return rep
}

func saveReport(path string, rep *report) {
	os.MkdirAll(filepath.Dir(path), 0o755)
	out, _ := json.MarshalIndent(rep, "", "  ")
	if err := os.WriteFile(path, append(out, '\n'), 0o644); err != nil {
		fmt.Fprintln(os.Stderr, "report:", err)
	}
}

func cmdOutput(dir string, name string, args ...string) string {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "unavailable"
	}
	return strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])
}

func meta(repo, target string) map[string]any {
	dirty := cmdOutput(repo, "git", "status", "--porcelain", "--", ".", ":!reports", ":!conformance/skips.json") != ""
	return map[string]any{
		"date":       time.Now().UTC().Format(time.RFC3339),
		"machine":    os.Getenv("HEARTWOOD_MACHINE"),
		"os":         runtime.GOOS + "/" + runtime.GOARCH,
		"cpus":       runtime.NumCPU(),
		"go":         runtime.Version(),
		"java":       cmdOutput(repo, "java", "-version"),
		"node":       cmdOutput(repo, "node", "--version"),
		"python":     cmdOutput(repo, venvPython(os.Getenv("HEARTWOOD_DATA"), "confluent"), "--version"),
		"git_commit": cmdOutput(repo, "git", "rev-parse", "HEAD"),
		"git_dirty":  dirty,
		"command":    "hw-matrix " + strings.Join(os.Args[1:], " "),
		"target":     target,
		"ci_run":     os.Getenv("GITHUB_RUN_ID"),
		"ci_sha":     os.Getenv("GITHUB_SHA"),
		"oracle":     "Apache Kafka 4.4.0 (see conformance/PINS.md)",
	}
}

// summarize derives the status of all 108 cells from the two legs. The denominator
// is always the whole matrix.
func summarize(def *matrixDef, rep *report) {
	counts := map[string]int{}
	rep.Cells = map[string]string{}
	get := func(leg, id string) string {
		if l := rep.Legs[leg]; l != nil {
			return l.Cells[id].Status
		}
		return ""
	}
	for _, c := range def.Clients {
		for _, o := range def.Operations {
			id := c.ID + "/" + o.ID
			k, h := get("kafka", id), get("heartwood", id)
			var st string
			switch _, na := def.notApplicable(c.ID, o.ID); {
			case na:
				st = "not_applicable"
			case k == "fail":
				st = "invalid_fails_on_kafka"
			case h == "fail":
				st = "failed"
			case h == "pass" && k == "pass":
				st = "passed"
			case h == "pass" && o.KafkaLeg == "ci-linux" && rep.ci != nil &&
				rep.ci.Legs["kafka"] != nil && rep.ci.Legs["kafka"].Cells[id].Status == "pass" &&
				rep.ci.Legs["heartwood"] != nil && rep.ci.Legs["heartwood"].Cells[id].Status == "pass":
				// Proven where it can be: both legs passed in the Linux CI run.
				st = "passed_kafka_leg_proven_in_linux_ci"
			case h == "pass" && o.KafkaLeg == "ci-linux":
				st = "passed_heartwood_kafka_leg_pending_ci"
			case h == "pass":
				st = "passed_heartwood_kafka_leg_not_run"
			case k == "pass":
				st = "kafka_only_so_far"
			default:
				st = "not_run"
			}
			rep.Cells[id] = st
			counts[st]++
		}
	}
	total := len(def.Clients) * len(def.Operations)
	rep.Summary = map[string]any{
		"total":                                 total,
		"not_applicable":                        counts["not_applicable"],
		"applicable":                            total - counts["not_applicable"],
		"passed":                                counts["passed"],
		"passed_kafka_leg_proven_in_linux_ci":   counts["passed_kafka_leg_proven_in_linux_ci"],
		"passed_heartwood_kafka_leg_pending_ci": counts["passed_heartwood_kafka_leg_pending_ci"],
		"passed_heartwood_kafka_leg_not_run":    counts["passed_heartwood_kafka_leg_not_run"],
		"failed":                                counts["failed"],
		"invalid_fails_on_kafka":                counts["invalid_fails_on_kafka"],
		"kafka_only_so_far":                     counts["kafka_only_so_far"],
		"not_run":                               counts["not_run"],
	}
}

func printSummary(rep *report) {
	out, _ := json.MarshalIndent(rep.Summary, "", "  ")
	fmt.Println(string(out))
}

var symbols = map[string]string{
	"passed": "pass", "not_applicable": "n/a", "failed": "FAIL", "invalid_fails_on_kafka": "INVALID",
	"passed_heartwood_kafka_leg_pending_ci": "pass*", "passed_heartwood_kafka_leg_not_run": "pass?",
	"passed_kafka_leg_proven_in_linux_ci": "pass (CI)",
	"kafka_only_so_far":                   "kafka only", "not_run": "-",
}

func markdown(def *matrixDef, rep *report) string {
	var b strings.Builder
	b.WriteString("# Client matrix (gate G1)\n\nGenerated by `hw-matrix -summary` from `reports/matrix.json`. Do not edit.\n\n")
	b.WriteString("| Operation |")
	for _, c := range def.Clients {
		b.WriteString(" " + c.ID + " |")
	}
	b.WriteString("\n|---|" + strings.Repeat("---|", len(def.Clients)) + "\n")
	for _, o := range def.Operations {
		b.WriteString("| " + o.ID + " |")
		for _, c := range def.Clients {
			b.WriteString(" " + symbols[rep.Cells[c.ID+"/"+o.ID]] + " |")
		}
		b.WriteString("\n")
	}
	b.WriteString("\n`pass`: passed against Apache Kafka 4.4.0 and against Heartwood. `pass (CI)`: passed against Heartwood here, and against both Kafka and Heartwood in the Linux CI run recorded in `reports/matrix-ci.json` (the operation cannot run against Kafka on Windows). `pass*`: passed against Heartwood; the Kafka leg of this operation runs only in Linux CI and no CI report has been committed yet. `pass?`: passed against Heartwood, Kafka leg not yet run. `kafka only`: the test is proven against Kafka, Heartwood not yet run or not yet implemented. `-`: not run yet (later milestone). `n/a`: not applicable, reason in `matrix/matrix.json`.\n\n")
	keys := []string{"total", "not_applicable", "applicable", "passed", "passed_kafka_leg_proven_in_linux_ci", "passed_heartwood_kafka_leg_pending_ci", "passed_heartwood_kafka_leg_not_run", "failed", "invalid_fails_on_kafka", "kafka_only_so_far", "not_run"}
	b.WriteString("| Count | |\n|---|---:|\n")
	for _, k := range keys {
		fmt.Fprintf(&b, "| %s | %v |\n", k, rep.Summary[k])
	}
	return b.String()
}

// skipList is the committed list of every cell that is not a full pass, each with
// its reason (COMMON rule: full denominators, nothing dropped silently). It is
// derived from the same data as the summary, so the two cannot disagree.
func skipList(def *matrixDef, rep *report) map[string]any {
	type entry struct {
		Cell   string `json:"cell"`
		Status string `json:"status"`
		Reason string `json:"reason"`
	}
	var entries []entry
	counts := map[string]int{}
	for _, c := range def.Clients {
		for _, o := range def.Operations {
			id := c.ID + "/" + o.ID
			st := rep.Cells[id]
			if st == "passed" || st == "passed_kafka_leg_proven_in_linux_ci" {
				continue
			}
			reason := ""
			switch st {
			case "not_applicable":
				reason, _ = def.notApplicable(c.ID, o.ID)
			case "passed_heartwood_kafka_leg_pending_ci":
				reason = "Passes against Heartwood. The Kafka leg of this operation runs only in Linux CI (see matrix.json), and that CI job has not run yet, so the test is not yet proven against Kafka."
			case "not_run":
				m := def.milestone(c.ID, o.ID)
				reason = fmt.Sprintf("Not attempted: belongs to milestone %d.", m)
				for _, ov := range def.Overrides {
					if ov.Client == c.ID && ov.Operation == o.ID {
						reason += " " + ov.Reason
					}
				}
			default:
				for _, leg := range []string{"kafka", "heartwood"} {
					if l := rep.Legs[leg]; l != nil && l.Cells[id].Status == "fail" {
						reason += leg + " leg: " + l.Cells[id].Detail + " "
					}
				}
			}
			counts[st]++
			entries = append(entries, entry{id, st, strings.TrimSpace(reason)})
		}
	}
	var extras []string
	for _, leg := range []string{"kafka", "heartwood"} {
		l := rep.Legs[leg]
		if l == nil {
			continue
		}
		if sw, ok := l.Extras["version-sweep"].(map[string]any); ok && sw["skipped"] != nil {
			extras = append(extras, fmt.Sprintf("version sweep, %s leg: skipped %v: %v", leg, sw["skipped"], sw["skipped_reason"]))
		}
	}
	return map[string]any{
		"about":       "Every cell of the G1 matrix that is not a pass on both legs, with its reason. Written by hw-matrix -summary from reports/matrix.json; do not edit.",
		"total_cells": len(def.Clients) * len(def.Operations),
		"passed":      rep.Summary["passed"],
		"listed_here": len(entries),
		"by_status":   counts,
		"cells":       entries,
		"other_skips": extras,
	}
}
