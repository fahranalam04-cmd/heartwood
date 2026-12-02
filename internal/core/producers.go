package core

import (
	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// The idempotent producer (DESIGN.md 8).
//
// A producer is given an id by InitProducerId and numbers its batches per
// partition. The broker remembers, per partition and producer, the epoch and the
// last sequence it appended, plus the last few batches, so that a batch retried
// after a lost response is recognised and answered with the offset it was given
// the first time, instead of being appended again.
//
// That memory is a pure function of the partition's log: it is rebuilt from the
// batch headers when the partition is opened, and updated by the same code on
// every append. Nothing about it is stored separately, so it survives a restart
// for the same reason the records do, and in M3 every replica will hold the same
// table because every replica holds the same log.

// producerIDBlock is how many ids one metadata record hands to a node.
const producerIDBlock = 1000

// recentBatches is how many of a producer's latest batches are remembered for
// duplicate detection. Kafka uses five, which is also the most in-flight requests
// an idempotent client may have.
const recentBatches = 5

type batchMeta struct {
	firstSeq, lastSeq int32
	base, last        int64
}

type producerEntry struct {
	epoch   int16
	lastSeq int32
	recent  []batchMeta // oldest first, at most recentBatches
}

// noteProducerBatch records an appended (or recovered) idempotent batch.
func (p *partition) noteProducerBatch(h record.Header) {
	if h.ProducerID < 0 {
		return
	}
	if p.producers == nil {
		p.producers = map[int64]*producerEntry{}
	}
	e := p.producers[h.ProducerID]
	if e == nil || h.ProducerEpoch != e.epoch {
		e = &producerEntry{epoch: h.ProducerEpoch}
		p.producers[h.ProducerID] = e
	}
	last := lastSequence(h)
	e.lastSeq = last
	e.recent = append(e.recent, batchMeta{h.BaseSequence, last, h.BaseOffset, h.LastOffset()})
	if len(e.recent) > recentBatches {
		e.recent = e.recent[1:]
	}
}

// lastSequence is the sequence number of a batch's last record. Sequence numbers
// wrap from the largest int32 back to zero.
func lastSequence(h record.Header) int32 {
	return int32((int64(h.BaseSequence) + int64(h.LastOffsetDelta)) & 0x7fffffff)
}

func nextSequence(seq int32) int32 {
	if seq == 0x7fffffff {
		return 0
	}
	return seq + 1
}

// checkSequence decides what to do with an idempotent batch before it is
// appended. The rules are Kafka's:
//
//   - a batch whose sequence range equals one of the producer's last five batches
//     is a retry: answer with that batch's offsets and append nothing;
//   - an older epoch than the one on record is refused (INVALID_PRODUCER_EPOCH);
//   - a newer epoch must start at sequence 0;
//   - otherwise the batch must continue exactly where the last one ended, or it
//     is OUT_OF_ORDER_SEQUENCE_NUMBER (a gap means a batch was lost, and
//     appending would silently reorder or drop records);
//   - a producer the partition has no record of is accepted at any sequence: its
//     history may have been removed by retention.
func (p *partition) checkSequence(h record.Header) (dup *batchMeta, code int16) {
	e := p.producers[h.ProducerID]
	if e == nil {
		return nil, errNone
	}
	switch {
	case h.ProducerEpoch < e.epoch:
		return nil, errInvalidProducerEpoch
	case h.ProducerEpoch > e.epoch:
		if h.BaseSequence != 0 {
			return nil, errOutOfOrderSequence
		}
		return nil, errNone
	}
	last := lastSequence(h)
	for i := range e.recent {
		if e.recent[i].firstSeq == h.BaseSequence && e.recent[i].lastSeq == last {
			return &e.recent[i], errNone
		}
	}
	if h.BaseSequence != nextSequence(e.lastSeq) {
		return nil, errOutOfOrderSequence
	}
	return nil, errNone
}

// rebuildProducers reconstructs the producer table from the log's batch headers.
func (p *partition) rebuildProducers() error {
	p.producers = nil
	return p.log.ScanHeaders(func(h record.Header) bool {
		p.noteProducerBatch(h)
		return true
	})
}

// ---------------------------------------------------------------- producer ids

// pidAllocator hands out producer ids from the node's current block.
type pidAllocator struct {
	next, end int64        // ids in [next, end) are free to hand out
	waiting   []*pendingOp // InitProducerId requests waiting for a new block
	asking    bool         // the metadata leader has been asked for a block
	askedAt   int64
}

func (n *Node) handleInitProducerId(req *Request) {
	body := req.Body.(*kmsg.InitProducerIdRequest)
	op := &pendingOp{n: n, req: req}
	if body.TransactionalId != nil {
		// Transactions are not implemented, and a transactional id asks for one.
		resp := &kmsg.InitProducerIdResponse{}
		resp.SetDefaults()
		resp.ErrorCode, resp.ProducerId, resp.ProducerEpoch = errUnsupportedVersion, -1, -1
		n.reply(req, resp)
		return
	}
	n.pids.waiting = append(n.pids.waiting, op)
	n.servePIDs()
	if !op.done {
		n.park(op, 30_000, func() {
			resp := &kmsg.InitProducerIdResponse{}
			resp.SetDefaults()
			resp.ErrorCode, resp.ProducerId, resp.ProducerEpoch = errRequestTimedOut, -1, -1
			n.finish(op, resp)
		})
	}
}

// servePIDs answers waiting InitProducerId requests from the current block, and
// proposes a new block through the metadata log when the current one is used up.
// An idempotent producer without a transactional id always gets a fresh id with
// epoch 0, as in Kafka.
func (n *Node) servePIDs() {
	a := &n.pids
	for len(a.waiting) > 0 && a.next < a.end {
		op := a.waiting[0]
		a.waiting = a.waiting[1:]
		if op.done {
			continue // its connection went away
		}
		resp := &kmsg.InitProducerIdResponse{}
		resp.SetDefaults()
		resp.ProducerId, resp.ProducerEpoch = a.next, 0
		a.next++
		n.finish(op, resp)
	}
	if len(a.waiting) == 0 || a.asking {
		return
	}
	// The metadata leader allocates the block; it becomes this node's when the
	// record is applied here (applyRecord), and only for this incarnation.
	a.asking, a.askedAt = true, n.now.Mono
	n.sendIntent(intentProducerIDs)
}

// failPIDWaiters answers every waiting InitProducerId with an error.
func (n *Node) failPIDWaiters(code int16) {
	a := &n.pids
	a.asking = false
	waiting := a.waiting
	a.waiting = nil
	for _, op := range waiting {
		resp := &kmsg.InitProducerIdResponse{}
		resp.SetDefaults()
		resp.ErrorCode, resp.ProducerId, resp.ProducerEpoch = code, -1, -1
		n.finish(op, resp)
	}
}
