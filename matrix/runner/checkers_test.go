package main

import (
	"strconv"
	"strings"
	"testing"
)

// The cell checkers below decide pass or fail from what a client reported and what
// the harness read back. A checker that cannot fail proves nothing, so each one is
// shown a correct result (must pass) and deliberately wrong ones (must fail, for the
// stated reason). These are the checkers' negative controls; the exactly-once
// checker also has one against live brokers (hw-matrix -controls).

func wantErr(t *testing.T, name string, err error, fragment string) {
	t.Helper()
	switch {
	case err == nil:
		t.Errorf("%s: the checker accepted a wrong result", name)
	case !strings.Contains(err.Error(), fragment):
		t.Errorf("%s: rejected, but for another reason: %v (want %q)", name, err, fragment)
	}
}

func goodPhases() []map[string][]int {
	return []map[string][]int{
		{"A": {0, 1}, "B": {2, 3}},
		{"A": {0}, "B": {1, 2}, "C": {3}},
		{"B": {0, 1}, "C": {2, 3}},
	}
}

func TestGroupAssignmentChecker(t *testing.T) {
	if err := checkAssignments(goodPhases(), 4); err != nil {
		t.Fatalf("a correct rebalance history was rejected: %v", err)
	}
	p := goodPhases()
	wantErr(t, "a phase is missing", checkAssignments(p[:2], 4), "settled assignments")
	p = goodPhases()
	p[1]["B"] = []int{0, 1, 2}
	wantErr(t, "a partition has two owners", checkAssignments(p, 4), "owned by both")
	p = goodPhases()
	p[1]["B"] = []int{1}
	wantErr(t, "a partition has no owner", checkAssignments(p, 4), "has no owner")
	p = goodPhases()
	p[1] = map[string][]int{"A": {0, 1}, "B": {2, 3}}
	wantErr(t, "the third member never got partitions", checkAssignments(p, 4), "members own partitions")
	p = goodPhases()
	p[0] = map[string][]int{"A": {0, 1, 2, 3}, "B": {}}
	wantErr(t, "a member owns nothing", checkAssignments(p, 4), "owns nothing")
	p = goodPhases()
	p[2] = map[string][]int{"A": {0}, "B": {1, 2}, "C": {3}}
	wantErr(t, "the member that left still owns partitions", checkAssignments(p, 4), "members own partitions")
	p = goodPhases()
	p[2] = map[string][]int{"B": {0, 1}, "D": {2, 3}}
	wantErr(t, "a stranger holds partitions after the leave", checkAssignments(p, 4), "unknown member")
}

func resumed(first, n int) []fetched {
	var out []fetched
	for i := first; i < first+n; i++ {
		out = append(out, fetched{O: int64(i), K: recordKey(i)})
	}
	return out
}

func TestResumeChecker(t *testing.T) {
	const committed, rest = 40, 60
	if err := checkResumed(resumed(committed, rest), committed, rest); err != nil {
		t.Fatalf("a correct resume was rejected: %v", err)
	}
	const wrongPlace = "should have resumed at the committed offset"
	wantErr(t, "resumed from the start, ignoring the commit", checkResumed(resumed(0, rest), committed, rest), wrongPlace)
	wantErr(t, "resumed one record late", checkResumed(resumed(committed+1, rest), committed, rest), wrongPlace)
	wantErr(t, "resumed one record early", checkResumed(resumed(committed-1, rest), committed, rest), wrongPlace)
	wantErr(t, "too few records", checkResumed(resumed(committed, 10), committed, rest), "returned 10 records")
	gap := resumed(committed, rest)
	gap[5].O++
	wantErr(t, "a record was skipped", checkResumed(gap, committed, rest), wrongPlace)
	wrongKey := resumed(committed, rest)
	wrongKey[7].K = recordKey(3)
	wantErr(t, "an offset holds another record", checkResumed(wrongKey, committed, rest), wrongPlace)
}

func logOf(topic string, order ...int) []refRecord {
	var out []refRecord
	for off, i := range order {
		out = append(out, refRecord{Partition: 0, Offset: int64(off), Key: recordKey(i), Value: recordValue(topic, i, 4)})
	}
	return out
}

func TestExactlyOnceChecker(t *testing.T) {
	const topic = "t"
	index := func(r refRecord) (int, bool) { return standardIndex(topic, r, 4) }
	if err := exactlyOnceInOrder(logOf(topic, 0, 1, 2, 3, 4), 5, 0, index); err != nil {
		t.Fatalf("a correct log was rejected: %v", err)
	}
	wantErr(t, "a duplicate", exactlyOnceInOrder(logOf(topic, 0, 1, 2, 2, 3, 4), 5, 1, index), "in the log twice")
	wantErr(t, "a lost record", exactlyOnceInOrder(logOf(topic, 0, 1, 3, 4), 5, 0, index), "missing from the log")
	wantErr(t, "reordered records", exactlyOnceInOrder(logOf(topic, 0, 2, 1, 3, 4), 5, 0, index), "order was not preserved")
	hole := logOf(topic, 0, 1, 2, 3, 4)
	hole[3].Offset, hole[4].Offset = 4, 5
	wantErr(t, "a hole in the offsets", exactlyOnceInOrder(hole, 5, 0, index), "was expected")
	foreign := logOf(topic, 0, 1, 2, 3, 4)
	foreign[2].Value = "something else"
	wantErr(t, "a record nobody wrote", exactlyOnceInOrder(foreign, 5, 0, index), "unexpected record")
}

// The positive sample has the shape the live check matches in real kafka-dump-log
// output; what this test adds is that near misses are not accepted.
func TestOffsetsDecoderPattern(t *testing.T) {
	line := func(group, topic string, offset int) string {
		return `| offset: 0 CreateTime: 1 keySize: 30 valueSize: 28 sequence: -1 headerKeys: [] ` +
			`key: {"type":"1","data":{"group":"` + group + `","topic":"` + topic + `","partition":0}} ` +
			`payload: {"version":"3","data":{"offset":` + strconv.Itoa(offset) + `,"leaderEpoch":-1,"metadata":"","commitTimestamp":1}}`
	}
	seen := offsetCommitPattern("g", "t.1", 123)
	if !seen.MatchString(line("g", "t.1", 123)) {
		t.Fatal("the pattern does not recognise the commit it is looking for")
	}
	for name, out := range map[string]string{
		"another offset":          line("g", "t.1", 124),
		"an offset it prefixes":   line("g", "t.1", 1234),
		"another group":           line("g2", "t.1", 123),
		"another topic":           line("g", "t.2", 123),
		"a dot is not a wildcard": line("g", "tx1", 123),
		"nothing decoded":         "",
	} {
		if seen.MatchString(out) {
			t.Errorf("%s: the pattern accepted output that does not show the commit", name)
		}
	}
}

func TestFailoverChecker(t *testing.T) {
	log := func(ids ...int) []string {
		var out []string
		for _, i := range ids {
			out = append(out, recordKey(i))
		}
		return out
	}
	var all []int
	for i := 0; i < failoverCount; i++ {
		all = append(all, i)
	}
	if err := judgeFailover(log(all...), append([]int(nil), all...), nil, true, 60); err != nil {
		t.Fatalf("a correct failover was rejected: %v", err)
	}
	// An application-level resend may duplicate; that is allowed, and only that.
	withDup := append(log(all...), recordKey(17))
	if err := judgeFailover(withDup, append([]int(nil), all...), []int{17}, true, 60); err != nil {
		t.Fatalf("a duplicate of a record the application sent twice was rejected: %v", err)
	}
	wantErr(t, "a duplicate nobody asked for", judgeFailover(withDup, append([]int(nil), all...), nil, true, 60), "never sent it again")
	wantErr(t, "an acknowledged record is missing", judgeFailover(log(all[:200]...), append([]int(nil), all...), nil, true, 60), "is not in the log")
	wantErr(t, "the client stopped at the failover", judgeFailover(log(all...), append([]int(nil), all[:100]...), nil, false, 60), "did not recover")
	wantErr(t, "not every record got through", judgeFailover(log(all...), append([]int(nil), all[1:]...), nil, true, 60), "did not carry on")
	wantErr(t, "a gap in the offsets", judgeFailover(append(log(all...), "<offset 9 after 300 records>"), append([]int(nil), all...), nil, true, 60), "gap")
	// A kill that came before the client had written anything, or after it had
	// written nearly everything, tested no failover, whatever the log looks like.
	wantErr(t, "the leader was gone before the client started", judgeFailover(log(all...), append([]int(nil), all...), nil, true, 0), "no failover was tested")
	wantErr(t, "the leader was killed after the client was done", judgeFailover(log(all...), append([]int(nil), all...), nil, true, failoverCount), "no failover was tested")
	// Without retries (Kafka's VerifiableProducer) losing sends during the failover is
	// expected, as long as later ones got through.
	some := append(append([]int(nil), all[:90]...), all[150:]...)
	if err := judgeFailover(log(some...), some, nil, false, 60); err != nil {
		t.Fatalf("a client without retries that recovered was rejected: %v", err)
	}
}
