package sim

import (
	"bytes"
	"fmt"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/internal/storage"
)

// The checker (docs/DESIGN.md 9). It works from the history the clients saw and
// from direct inspection of the nodes. Every violation message starts with the
// number of the invariant it breaks:
//
//	1 no acknowledged record is lost
//	2 offsets are gap-free and ordered as acknowledged
//	3 no duplicates from an idempotent producer
//	4 committed offsets never regress
//	5 at most one leader per group per term        (checked in sim.go, as leaders are elected)
//	6 replicas' committed prefixes agree
//	7 a crash forgets nothing acknowledged          (checked in sim.go, at every restart)
//	8 a node failed an internal check or could not restart
//	0 the cluster did not converge after healing    (not an invariant: reported separately)

// ack is a produce request that was answered with success.
type ack struct {
	client     int
	partition  int32
	base       int64
	ids        []string
	all        bool // acks=all: the records must survive anything
	idempotent bool
	sent       int64 // when the batch was first sent
	acked      int64
	event      int // the event in which the answer reached the client
}

type history struct {
	acks        []ack
	sentIDs     map[string]bool    // every record ever sent -> its producer is idempotent
	observed    []map[int64]string // per partition: offset -> record a reader saw during the run
	observedEnd []int64
	final       []map[int64]string // per partition: the read-back through the client API at the end
	verified    map[string]int64   // "group/a/b" -> offset below which two replicas were found identical
}

func (h *history) init(partitions int32) {
	h.sentIDs, h.verified = map[string]bool{}, map[string]int64{}
	for i := int32(0); i < partitions; i++ {
		h.observed = append(h.observed, map[int64]string{})
		h.final = append(h.final, map[int64]string{})
		h.observedEnd = append(h.observedEnd, 0)
	}
}

func (h *history) sent(partition int32, ids []string, idempotent bool) {
	if h.sentIDs == nil {
		return
	}
	for _, id := range ids {
		h.sentIDs[id] = idempotent
	}
}

func (h *history) acked(a ack) { h.acks = append(h.acks, a) }

// read records what a reader saw at an offset. Two reads of one offset must agree:
// Fetch only returns committed records.
func (h *history) read(partition int32, offset int64, id string, final bool, w *World) {
	m := h.observed[partition]
	if final {
		m = h.final[partition]
	}
	if prev, seen := m[offset]; seen && prev != id {
		w.violate("2: partition %d offset %d was read as record %s and later as record %s", partition, offset, prev, id)
	}
	m[offset] = id
	if !final && offset >= h.observedEnd[partition] {
		h.observedEnd[partition] = offset + 1
	}
}

// ---------------------------------------------------------------- invariant 6

func readRange(l *storage.Log, from, to int64) ([]byte, error) {
	var out []byte
	for from < to {
		data, err := l.Read(from, 1<<20, to)
		if err != nil {
			return nil, err
		}
		if data == nil {
			break
		}
		out = append(out, data...)
		for rest := data; len(rest) > 0; {
			h, err := record.ParseHeader(rest)
			if err != nil {
				return nil, err
			}
			from = h.NextOffset()
			rest = rest[h.Size():]
		}
	}
	return out, nil
}

// checkPrefixes compares every pair of running nodes, group by group: below the
// smaller of their two high watermarks the epoch tables must agree and the bytes
// must be identical. Ranges already found identical are not read again during the
// run; the final call (after the run has healed) reads everything from the start.
func (w *World) checkPrefixes() {
	full := w.healing
	var infos [][]core.GroupInfo
	for _, n := range w.nodes {
		if n.up {
			infos = append(infos, n.core.Groups())
		} else {
			infos = append(infos, nil)
		}
	}
	for a := range infos {
		for _, ga := range infos[a] {
			for b := a + 1; b < len(infos); b++ {
				for _, gb := range infos[b] {
					if gb.TopicID != ga.TopicID || gb.Partition != ga.Partition {
						continue
					}
					w.comparePrefix(ga, gb, a, b, full)
				}
			}
		}
	}
}

func (w *World) comparePrefix(ga, gb core.GroupInfo, a, b int, full bool) {
	upTo := min(ga.HighWatermark, gb.HighWatermark)
	name := ga.Name()
	key := fmt.Sprintf("%s/%d/%d", name, a, b)
	from := max(ga.Log.Start(), gb.Log.Start())
	if !full {
		from = max(from, w.hist.verified[key])
	}
	ea, eb := ga.Log.Epochs(), gb.Log.Epochs()
	for i := 0; i < len(ea) && i < len(eb); i++ {
		if ea[i].Start >= upTo && eb[i].Start >= upTo {
			break
		}
		if ea[i] != eb[i] {
			w.violate("6: %s: nodes %d and %d disagree on the epoch table below their high watermark %d: %v against %v", name, a+1, b+1, upTo, ea, eb)
			return
		}
	}
	if from >= upTo {
		return
	}
	da, err := readRange(ga.Log, from, upTo)
	if err != nil {
		w.violate("6: %s: node %d cannot read its log from %d to its high watermark %d: %v", name, a+1, from, upTo, err)
		return
	}
	db, err := readRange(gb.Log, from, upTo)
	if err != nil {
		w.violate("6: %s: node %d cannot read its log from %d to its high watermark %d: %v", name, b+1, from, upTo, err)
		return
	}
	if !bytes.Equal(da, db) {
		w.violate("6: %s: nodes %d and %d hold different bytes between offsets %d and %d, below both high watermarks", name, a+1, b+1, from, upTo)
		return
	}
	w.hist.verified[key] = upTo
}

// ---------------------------------------------------------------- the end of a run

// finalReads reads every partition back through the client API, from offset 0 to
// the leader's high watermark, and has every committer read its offset once more.
func (w *World) finalReads() {
	first := len(w.clients)
	for _, n := range w.nodes {
		for _, g := range n.core.Groups() {
			if g.Topic == dataTopic && g.Role == "leader" {
				f := &fetcher{base: base{w: w, id: len(w.clients)}, partition: g.Partition, leader: -1, final: true, upTo: g.HighWatermark}
				w.clients = append(w.clients, f)
				f.begin(1)
			}
		}
	}
	for _, c := range w.clients[:first] {
		if cm, ok := c.(*committer); ok {
			cm.final = true
			cm.begin(1)
		}
	}
	finished := func() bool {
		for _, c := range w.clients {
			switch c := c.(type) {
			case *fetcher:
				if c.final && !c.done {
					return false
				}
			case *committer:
				if !c.checked {
					return false
				}
			}
		}
		return true
	}
	deadline := w.now + settleMaxMs*ms
	for !finished() && w.now < deadline && w.step() {
	}
	if !finished() {
		w.violate("0: reading the logs back through the client API did not finish within %d s of virtual time", settleMaxMs/1000)
	}
}

type logRecord struct {
	id  string
	pid int64
	seq int32
}

// leaderLog parses a partition of the data topic straight from the leader's disk,
// below its high watermark, checking that the offsets are gap-free.
func (w *World) leaderLog(partition int32) ([]logRecord, bool) {
	for _, n := range w.nodes {
		if !n.up {
			continue
		}
		for _, g := range n.core.Groups() {
			if g.Topic != dataTopic || g.Partition != partition || g.Role != "leader" {
				continue
			}
			data, err := readRange(g.Log, g.Log.Start(), g.HighWatermark)
			if err != nil {
				w.violate("2: partition %d: the leader cannot read its own log: %v", partition, err)
				return nil, false
			}
			var out []logRecord
			for rest := data; len(rest) > 0; {
				h, err := record.ParseHeader(rest)
				if err != nil {
					w.violate("2: partition %d: the leader's log does not parse: %v", partition, err)
					return nil, false
				}
				if h.BaseOffset != int64(len(out)) {
					w.violate("2: partition %d: offset %d follows offset %d in the final log", partition, h.BaseOffset, len(out)-1)
					return nil, false
				}
				record.EachRecord(rest[:h.Size()], func(r record.Record) bool {
					out = append(out, logRecord{string(r.Key), h.ProducerID, h.BaseSequence + r.OffsetDelta})
					return true
				})
				rest = rest[h.Size():]
			}
			return out, true
		}
	}
	return nil, false
}

// judge checks invariants 1 to 3 against the final logs.
func (w *World) judge() {
	if !w.res.Converged {
		return // there is no final log to judge against; the run is reported as not converged
	}
	h := &w.hist
	for p := int32(0); p < w.prof.Partitions; p++ {
		log, ok := w.leaderLog(p)
		if !ok {
			continue
		}
		w.res.Stats.FinalRecords += len(log)
		at := func(off int64) string {
			if off < 0 || off >= int64(len(log)) {
				return "nothing"
			}
			return "record " + log[off].id
		}
		type pidSeq struct {
			pid int64
			seq int32
		}
		seenSeq := map[pidSeq]int64{}
		seenID := map[string]int64{}
		for off, r := range log {
			idempotent, known := h.sentIDs[r.id]
			if !known {
				w.violate("2: partition %d offset %d holds record %s, which no producer sent", p, off, r.id)
				continue
			}
			if got := h.final[p][int64(off)]; got != r.id {
				w.violate("2: partition %d offset %d: the leader's disk holds record %s, the read through the client API returned %q", p, off, r.id, got)
			}
			if r.pid >= 0 {
				k := pidSeq{r.pid, r.seq}
				if first, dup := seenSeq[k]; dup {
					w.violate("3: partition %d: producer id %d sequence %d is in the log twice, at offsets %d and %d", p, r.pid, r.seq, first, off)
				}
				seenSeq[k] = int64(off)
			}
			if first, dup := seenID[r.id]; dup && idempotent {
				w.violate("3: partition %d: record %s of an idempotent producer is in the log twice, at offsets %d and %d", p, r.id, first, off)
			}
			seenID[r.id] = int64(off)
		}
		for i := range h.acks {
			a := &h.acks[i]
			if a.partition != p || !a.all {
				continue
			}
			for j, id := range a.ids {
				off := a.base + int64(j)
				if off >= int64(len(log)) || log[off].id != id {
					w.violateAt(a.event, "1: partition %d: record %s was acknowledged (acks=all) at offset %d; the final log has %s there", p, id, off, at(off))
					break
				}
			}
			for k := range h.acks {
				b := &h.acks[k]
				if b.partition == p && b.all && a.acked < b.sent && a.base >= b.base {
					w.violateAt(b.event, "2: partition %d: a batch acknowledged at offset %d before another was sent, which then got the lower offset %d", p, a.base, b.base)
					break
				}
			}
		}
		for off := int64(0); off < h.observedEnd[p]; off++ {
			if id, seen := h.observed[p][off]; seen && (off >= int64(len(log)) || log[off].id != id) {
				w.violate("1: partition %d: a consumer read record %s at offset %d during the run; the final log has %s there", p, id, off, at(off))
			}
		}
	}
}
