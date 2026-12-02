package core

import (
	"fmt"
	"testing"

	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/internal/testreport"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

func (h *harness) initProducer() *kmsg.InitProducerIdResponse {
	h.t.Helper()
	// No transactional id (null on the wire), which is what an idempotent producer sends.
	req := &kmsg.InitProducerIdRequest{TransactionTimeoutMs: 60000, ProducerId: -1, ProducerEpoch: -1}
	r := call[*kmsg.InitProducerIdResponse](h, 4, req)
	if r.ErrorCode != 0 {
		h.t.Fatalf("InitProducerId: error %d", r.ErrorCode)
	}
	return r
}

// idemBatch builds a batch of n records for (producer, epoch) starting at sequence seq.
func idemBatch(tag string, n int, pid int64, epoch int16, seq int32) []byte {
	b := testBatch(tag, n, 1)
	record.SetProducer(b, pid, epoch, seq)
	return b
}

func TestProducerIDsAreUniqueAcrossRestarts(t *testing.T) {
	h := newHarness(t)
	seen := map[int64]bool{}
	take := func(n int) {
		for i := 0; i < n; i++ {
			r := h.initProducer()
			if r.ErrorCode != 0 || r.ProducerEpoch != 0 || r.ProducerId < 0 || seen[r.ProducerId] {
				t.Fatalf("InitProducerId: %+v (seen before: %v)", r, seen[r.ProducerId])
			}
			seen[r.ProducerId] = true
		}
	}
	take(3)
	h.restart()
	take(3)
	h.crash(1, true)
	take(producerIDBlock + 5) // runs through a whole block and into the next
	// Several requests in one batch of events, before the block they need is committed.
	a, b := h.send(1, 4, &kmsg.InitProducerIdRequest{ProducerId: -1, ProducerEpoch: -1}), h.send(2, 5, &kmsg.InitProducerIdRequest{ProducerId: -1, ProducerEpoch: -1})
	got := map[int32]int64{}
	for _, r := range h.end() {
		got[r.corr] = r.body.(*kmsg.InitProducerIdResponse).ProducerId
	}
	if len(got) != 2 || got[a] == got[b] || seen[got[a]] || seen[got[b]] {
		t.Fatalf("concurrent InitProducerId: %v", got)
	}
	// A transactional id asks for transactions, which do not exist here.
	txn := &kmsg.InitProducerIdRequest{TransactionalId: kmsg.Str("tx"), ProducerId: -1, ProducerEpoch: -1}
	if r := call[*kmsg.InitProducerIdResponse](h, 4, txn); r.ErrorCode != errUnsupportedVersion || r.ProducerId != -1 {
		t.Fatalf("transactional InitProducerId: %+v", r)
	}
}

func TestSequenceRules(t *testing.T) {
	h := newHarness(t)
	h.mustCreate("t", 1)
	pid := h.initProducer().ProducerId
	expect := func(what string, b []byte, wantCode int16, wantBase int64) {
		t.Helper()
		pr := h.produce("t", 0, b)
		if pr.ErrorCode != wantCode || pr.BaseOffset != wantBase {
			t.Fatalf("%s: error %d base %d, want error %d base %d", what, pr.ErrorCode, pr.BaseOffset, wantCode, wantBase)
		}
	}
	first := idemBatch("a", 3, pid, 0, 0)
	expect("first batch", first, 0, 0)
	expect("retry of the first batch", idemBatch("a", 3, pid, 0, 0), 0, 0)
	expect("next batch", idemBatch("b", 2, pid, 0, 3), 0, 3)
	expect("retry of an earlier batch", idemBatch("a", 3, pid, 0, 0), 0, 0)
	expect("a gap in the sequence", idemBatch("c", 1, pid, 0, 9), errOutOfOrderSequence, -1)
	expect("an overlapping, different range", idemBatch("c", 2, pid, 0, 4), errOutOfOrderSequence, -1)
	if end := h.fetch("t", 0, 0).HighWatermark; end != 5 {
		t.Fatalf("log end %d after two batches and their retries, want 5", end)
	}
	// Five more batches push the first out of the remembered window: its retry can
	// no longer be told from a reordering, and is refused, never appended.
	for i := int32(0); i < 5; i++ {
		expect("filling the window", idemBatch("w", 1, pid, 0, 5+i), 0, int64(5+i))
	}
	expect("retry of a batch older than the window", idemBatch("a", 3, pid, 0, 0), errOutOfOrderSequence, -1)
	expect("retry of the newest batch", idemBatch("w", 1, pid, 0, 9), 0, 9)
	// Epochs.
	expect("a new epoch must start at sequence 0", idemBatch("e", 1, pid, 1, 4), errOutOfOrderSequence, -1)
	expect("a new epoch from sequence 0", idemBatch("e", 1, pid, 1, 0), 0, 10)
	expect("the old epoch is fenced", idemBatch("o", 1, pid, 0, 10), errInvalidProducerEpoch, -1)
	// A producer the partition has never seen may start anywhere: its history may
	// have been removed by retention.
	expect("unknown producer at a high sequence", idemBatch("u", 2, pid+500, 0, 77), 0, 11)
	expect("and continues from there", idemBatch("u", 1, pid+500, 0, 79), 0, 13)
	// Sequence numbers wrap from the largest int32 to zero.
	expect("up to the largest sequence", idemBatch("m", 2, pid+501, 0, 0x7ffffffe), 0, 14)
	expect("wrapping to zero", idemBatch("m", 1, pid+501, 0, 0), 0, 16)
	if end := h.fetch("t", 0, 0).HighWatermark; end != 17 {
		t.Fatalf("final log end %d, want 17", end)
	}
}

func TestSequenceStateSurvivesRestartAndCrash(t *testing.T) {
	h := newHarness(t)
	h.mustCreate("t", 1)
	pid := h.initProducer().ProducerId
	for i := int32(0); i < 4; i++ {
		if pr := h.produce("t", 0, idemBatch("r", 2, pid, 0, 2*i)); pr.ErrorCode != 0 {
			t.Fatalf("produce %d: %d", i, pr.ErrorCode)
		}
	}
	for round, bounce := range []func(){h.restart, func() { h.crash(9, true) }} {
		bounce()
		// The table was rebuilt from the log: the last batch is still recognised,
		// the next sequence is still expected, a gap is still refused.
		if pr := h.produce("t", 0, idemBatch("r", 2, pid, 0, 6)); pr.ErrorCode != 0 || pr.BaseOffset != 6 {
			t.Fatalf("round %d: retry after restart: %+v", round, pr)
		}
		if pr := h.produce("t", 0, idemBatch("x", 1, pid, 0, 20)); pr.ErrorCode != errOutOfOrderSequence {
			t.Fatalf("round %d: gap after restart: %d", round, pr.ErrorCode)
		}
	}
	if pr := h.produce("t", 0, idemBatch("n", 1, pid, 0, 8)); pr.ErrorCode != 0 || pr.BaseOffset != 8 {
		t.Fatalf("next sequence after restarts: %+v", pr)
	}
}

func TestRetryInTheSameBatchOfEventsWaitsForTheCommit(t *testing.T) {
	h := newHarness(t)
	h.mustCreate("t", 1)
	pid := h.initProducer().ProducerId
	// The original and its retry arrive before either is durable: neither may be
	// answered early, and both are answered with the same offset.
	a := h.send(1, 9, produceReq("t", 0, -1, idemBatch("d", 2, pid, 0, 0)))
	b := h.send(2, 9, produceReq("t", 0, -1, idemBatch("d", 2, pid, 0, 0)))
	if out := h.take(); len(out) != 0 {
		t.Fatalf("answered before the commit: %+v", out)
	}
	bases := map[int32]int64{}
	for _, r := range h.end() {
		pr := r.body.(*kmsg.ProduceResponse).Responses[0].PartitionResponses[0]
		if pr.ErrorCode != 0 {
			t.Fatalf("error %d", pr.ErrorCode)
		}
		bases[r.corr] = pr.BaseOffset
	}
	if len(bases) != 2 || bases[a] != 0 || bases[b] != 0 {
		t.Fatalf("offsets: %v", bases)
	}
	if hw := h.fetch("t", 0, 0).HighWatermark; hw != 2 {
		t.Fatalf("the retry was appended: log end %d", hw)
	}
}

// exactlyOnceTrial drives idempotent producers whose responses get lost (so they
// send batches again, sometimes several times) through node crashes, and then
// reads the log. Each producer's sequence numbers must appear exactly once, in
// order, with nothing missing that was ever acknowledged. It returns a description
// of the first violation, or "".
func exactlyOnceTrial(t testing.TB, seed uint64, plantBug bool) (violation string, batches, retries int) {
	h := newHarness(t, func(c *Config) {
		c.Seed = seed
		c.Log.SegmentBytes = 2500
		c.TestPlantNoDedup = plantBug
	})
	rnd := NewRand(seed*31 + 7)
	h.mustCreate("t", 1)
	type producer struct {
		id      int64
		nextSeq int32  // first sequence of the batch to send next
		pending []byte // the batch sent but not yet known to be acknowledged
		acked   int32  // sequences below this are acknowledged
	}
	producers := make([]*producer, 3)
	for i := range producers {
		producers[i] = &producer{id: h.initProducer().ProducerId}
	}
	steps := 30 + rnd.IntN(100)
	for step := 0; step < steps; step++ {
		p := producers[rnd.IntN(len(producers))]
		if p.pending == nil {
			n := 1 + rnd.IntN(3)
			p.pending = idemBatch(fmt.Sprintf("p%d-%d", p.id, p.nextSeq), n, p.id, 0, p.nextSeq)
			batches++
		} else {
			retries++
		}
		hd, _ := record.ParseHeader(p.pending)
		// The broker rewrites the batch in place; a client retries with its own copy.
		pr := h.produce("t", 0, append([]byte(nil), p.pending...))
		if pr.ErrorCode != 0 {
			return fmt.Sprintf("producer %d sequence %d: error %d", p.id, hd.BaseSequence, pr.ErrorCode), batches, retries
		}
		switch rnd.IntN(10) {
		case 0, 1, 2: // the response is lost: the producer will send the batch again
		case 3:
			// The node crashes. Whether or not the batch was answered, it was
			// synced before the answer, so the producer may count it or retry it.
			h.crash(rnd.Uint64(), true)
			if rnd.IntN(2) == 0 {
				break
			}
			fallthrough
		default:
			p.acked = hd.BaseSequence + hd.RecordCount
			p.nextSeq, p.pending = p.acked, nil
		}
	}
	next := map[int64]int32{}
	for _, b := range h.readAll("t", 0, 0) {
		hd, _ := record.ParseHeader(b)
		if hd.BaseSequence != next[hd.ProducerID] {
			kind := "a gap"
			if hd.BaseSequence < next[hd.ProducerID] {
				kind = "a duplicate"
			}
			return fmt.Sprintf("producer %d: %s: sequence %d at offset %d where %d was expected", hd.ProducerID, kind, hd.BaseSequence, hd.BaseOffset, next[hd.ProducerID]), batches, retries
		}
		next[hd.ProducerID] = hd.BaseSequence + hd.RecordCount
	}
	for _, p := range producers {
		if next[p.id] < p.acked {
			return fmt.Sprintf("producer %d: acknowledged up to sequence %d, the log ends at %d", p.id, p.acked, next[p.id]), batches, retries
		}
	}
	return "", batches, retries
}

func TestIdempotentRetriesAreExactlyOnce(t *testing.T) {
	trials := 300
	if testing.Short() {
		trials = 50
	}
	batches, retries := 0, 0
	for seed := uint64(1); seed <= uint64(trials); seed++ {
		v, b, r := exactlyOnceTrial(t, seed, false)
		if v != "" {
			t.Fatalf("seed %d: %s", seed, v)
		}
		batches, retries = batches+b, retries+r
	}
	if retries == 0 {
		t.Fatal("no retries were exercised")
	}
	t.Logf("%d trials, %d batches, %d retries through crashes: every sequence exactly once and in order", trials, batches, retries)
	testreport.Section(t, "core", "idempotent_producer", map[string]any{
		"trials": trials, "batches": batches, "retried_sends": retries, "violations": 0,
		"what": "single node on the simulated disk: producers resend batches after lost responses and across crashes; each producer's sequence numbers appear in the log exactly once and in order"})
}

// TestExactlyOnceCheckerCatchesMissingDedup is the negative control: with
// duplicate detection switched off behind a test-only flag, the same trials must
// find duplicates.
func TestExactlyOnceCheckerCatchesMissingDedup(t *testing.T) {
	trials, caught := 100, 0
	for seed := uint64(1); seed <= uint64(trials); seed++ {
		if v, _, _ := exactlyOnceTrial(t, seed, true); v != "" {
			caught++
		}
	}
	if caught == 0 {
		t.Fatal("a broker that appends every retry passed the exactly-once check")
	}
	t.Logf("missing deduplication detected in %d of %d trials", caught, trials)
	testreport.Section(t, "core", "idempotent_producer_negative_control", map[string]any{
		"planted_bug": "retried batches are appended again (Config.TestPlantNoDedup)", "trials": trials, "trials_where_checker_fired": caught})
}
