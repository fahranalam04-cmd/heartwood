package core

import (
	"errors"

	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/internal/storage"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// ---------------------------------------------------------------- Produce

func (n *Node) handleProduce(req *Request) {
	body := req.Body.(*kmsg.ProduceRequest)
	resp := &kmsg.ProduceResponse{}
	resp.SetDefaults()
	resp.Responses = make([]kmsg.ProduceResponseTopicProduceResponse, len(body.TopicData))
	op := &pendingOp{n: n, req: req, produce: resp}
	acks := body.Acks
	anyError := false
	var waits []*produceWait
	var later []func() // verdicts that first need proof this node still leads
	for ti := range body.TopicData {
		td := &body.TopicData[ti]
		tr := &resp.Responses[ti]
		tr.Name, tr.TopicId = td.Name, td.TopicId
		tr.PartitionResponses = make([]kmsg.ProduceResponsePartitionProduceResponse, len(td.PartitionData))
		var t *topic
		unknown := errUnknownTopicOrPartition
		if req.Version >= 13 {
			t, unknown = n.meta.byID[td.TopicId], errUnknownTopicID
		} else {
			t = n.meta.byName[td.Name]
		}
		for pi := range td.PartitionData {
			pd := &td.PartitionData[pi]
			pr := &tr.PartitionResponses[pi]
			pr.SetDefaults()
			pr.Index, pr.BaseOffset = pd.Index, -1
			pr.RecordErrors = []kmsg.ProduceResponseBatchIndexAndErrorMessage{}
			fail := func(code int16, msg string) {
				pr.ErrorCode, anyError = code, true
				if msg != "" {
					pr.ErrorMessage = kmsg.Str(msg)
				}
			}
			switch {
			case acks != -1 && acks != 0 && acks != 1:
				fail(errInvalidRequiredAcks, "")
				continue
			case t == nil:
				fail(unknown, "")
				continue
			case pd.Index < 0 || int(pd.Index) >= len(t.parts):
				fail(errUnknownTopicOrPartition, "")
				continue
			case t.internal:
				fail(errInvalidTopic, "Clients may not write to the offsets topic.")
				continue
			}
			p := t.parts[pd.Index]
			if p.failed {
				fail(errKafkaStorageError, "")
				continue
			}
			if !p.isLeader() {
				fail(errNotLeaderOrFollower, "")
				continue
			}
			if len(pd.Records) == 0 {
				continue // nothing to append; Kafka also answers this with no error
			}
			h, code, msg := n.validateProduced(t, pd.Records)
			if code != errNone {
				fail(code, msg)
				continue
			}
			if h.ProducerID >= 0 {
				dup, code := p.checkSequence(h)
				if code != errNone && p.r.multi && acks != 0 {
					// "Your sequence numbers do not follow what my log holds" is only
					// true if this log is the current one. A leader that has been
					// deposed without noticing lacks the producer's latest batches
					// and would send a healthy producer a fatal error, so the verdict
					// waits for a quorum to confirm the leadership (DESIGN.md 6.5).
					w := &produceWait{op: op, out: pr}
					waits = append(waits, w)
					op.waiting++
					later = append(later, func() {
						p.readBarrier(func(ok bool) {
							if ok {
								w.complete(code)
							} else {
								w.complete(errNotLeaderOrFollower)
							}
						})
					})
					continue
				}
				if code != errNone {
					fail(code, "")
					continue
				}
				if dup != nil && n.cfg.TestPlantNoDedup {
					dup = nil
				}
				if dup != nil {
					// A retry of a batch that is already in the log: answer with
					// the offsets it was given then, and append nothing.
					pr.BaseOffset, pr.LogStartOffset = dup.base, p.log.Start()
					if acks != 0 && !p.reached(dup.last, acks == -1) {
						w := &produceWait{op: op, last: dup.last, acksAll: acks == -1, out: pr}
						p.produceWaits = append(p.produceWaits, w)
						waits = append(waits, w)
						op.waiting++
					}
					continue
				}
			}
			base, last, err := p.append(pd.Records)
			if err != nil {
				fail(errKafkaStorageError, "")
				continue
			}
			pr.BaseOffset, pr.LogStartOffset = base, p.log.Start()
			if acks != 0 {
				w := &produceWait{op: op, last: last, acksAll: acks == -1, out: pr}
				p.produceWaits = append(p.produceWaits, w)
				waits = append(waits, w)
				op.waiting++
			}
		}
	}
	for _, f := range later {
		f()
	}
	if acks == 0 {
		// No response is sent for acks=0. If something was rejected the only way
		// to tell the client is to close the connection, which is what Kafka does.
		if anyError {
			n.out = append(n.out, Output{Conn: req.Conn, Kind: Close})
		} else {
			n.release(req)
		}
		return
	}
	n.settle(op, resp, int64(body.TimeoutMs), func() {
		for _, w := range waits {
			w.complete(errRequestTimedOut)
		}
	})
}

// validateProduced checks the record data of one partition of a produce request:
// exactly one well-formed, checksummed v2 batch of a size the topic accepts, and
// nothing the broker does not implement.
func (n *Node) validateProduced(t *topic, records []byte) (record.Header, int16, string) {
	h, err := record.Validate(records)
	switch {
	case errors.Is(err, record.ErrMagic):
		return h, errUnsupportedForMessageFmt, "Only record batches of message format v2 are accepted."
	case errors.Is(err, record.ErrTrailing):
		return h, errInvalidRecord, "A produce request must carry exactly one record batch per partition."
	case errors.Is(err, record.ErrInvalid):
		return h, errInvalidRecord, err.Error()
	case err != nil:
		return h, errCorruptMessage, err.Error()
	case len(records) > n.maxMessageBytes(t):
		return h, errMessageTooLarge, "The record batch is larger than max.message.bytes."
	case h.IsControl():
		return h, errInvalidRecord, "Clients may not write control batches."
	case h.IsTransactional():
		// Storing a transactional batch without transaction support would let a
		// read-committed consumer see records of a transaction that never commits.
		return h, errInvalidTxnState, "This broker does not implement transactions."
	case h.ProducerID >= 0 && (h.BaseSequence < 0 || h.ProducerEpoch < 0):
		return h, errInvalidRecord, "A batch with a producer id must carry an epoch and a sequence number."
	}
	return h, errNone, ""
}

// ---------------------------------------------------------------- Fetch

func (n *Node) handleFetch(req *Request) {
	body := req.Body.(*kmsg.FetchRequest)
	op := &pendingOp{n: n, req: req, fetch: body}
	// "That offset is beyond the end of the log" is a verdict a client acts on by
	// resetting its position, and it is only true if this log is the current one: a
	// leader deposed without noticing has a shorter log than its successor. So when
	// a fetch asks beyond the end, the leadership is confirmed with a quorum first
	// (DESIGN.md 6.5); unconfirmed, the answer is NOT_LEADER_OR_FOLLOWER.
	var beyond []*partition
	for ti := range body.Topics {
		ft := &body.Topics[ti]
		t := n.meta.byName[ft.Topic]
		if req.Version >= 13 {
			t = n.meta.byID[ft.TopicId]
		}
		for _, fp := range ft.Partitions {
			if t == nil || fp.Partition < 0 || int(fp.Partition) >= len(t.parts) {
				continue
			}
			p := t.parts[fp.Partition]
			if p.failed || !p.r.multi || !p.isLeader() || fp.FetchOffset <= p.log.End() {
				continue
			}
			seen := false
			for _, b := range beyond {
				seen = seen || b == p
			}
			if !seen {
				beyond = append(beyond, p)
			}
		}
	}
	if len(beyond) == 0 {
		op.endConfirmed = true
		n.retryFetch(op, false)
		return
	}
	pending, started, all := len(beyond), false, true
	for _, p := range beyond {
		p.readBarrier(func(ok bool) {
			all = all && ok
			if pending--; pending == 0 && started && !op.done {
				op.endConfirmed = all
				n.retryFetch(op, true)
			}
		})
	}
	started = true
	if pending == 0 {
		op.endConfirmed = all
		n.retryFetch(op, true)
		return
	}
	n.park(op, 5000, func() { n.retryFetch(op, true) })
}

// retryFetch evaluates a fetch. It answers if there is an error to report, enough
// data (min_bytes), no willingness to wait, or the deadline has passed (force).
// Otherwise the fetch stays parked on the partitions it reads, and is evaluated
// again when one of their high watermarks advances.
func (n *Node) retryFetch(op *pendingOp, force bool) {
	body := op.fetch
	resp, size, hasError, watched := n.buildFetch(op.req, body, op.endConfirmed)
	if force || hasError || size >= int(body.MinBytes) || body.MaxWaitMs <= 0 || len(watched) == 0 {
		n.finish(op, resp)
		return
	}
	if op.timer == nil {
		n.Stats.FetchesParked++
		n.park(op, int64(body.MaxWaitMs), func() { n.retryFetch(op, true) })
	}
	for _, p := range watched {
		op.watch(p)
	}
}

func (n *Node) buildFetch(req *Request, body *kmsg.FetchRequest, endConfirmed bool) (resp *kmsg.FetchResponse, size int, hasError bool, watched []*partition) {
	resp = &kmsg.FetchResponse{}
	resp.SetDefaults()
	resp.Responses = make([]kmsg.FetchResponseFetchableTopicResponse, len(body.Topics))
	replica := body.ReplicaId
	if req.Version >= 15 {
		replica = body.ReplicaState.ReplicaId
	}
	switch {
	case replica >= 0:
		// Heartwood nodes do not replicate through Kafka's follower fetch.
		resp.ErrorCode, hasError = errInvalidRequest, true
	case body.SessionId != 0:
		// Fetch sessions (KIP-227) are not implemented; the broker never hands out
		// a session id, so a request that names one is mistaken.
		resp.ErrorCode, hasError = errFetchSessionIDNotFound, true
	}
	remaining := int(body.MaxBytes)
	if remaining <= 0 {
		remaining = 1 << 30
	}
	for ti := range body.Topics {
		ft := &body.Topics[ti]
		tr := &resp.Responses[ti]
		tr.Topic, tr.TopicId = ft.Topic, ft.TopicId
		tr.Partitions = make([]kmsg.FetchResponsePartitionData, len(ft.Partitions))
		var t *topic
		unknown := errUnknownTopicOrPartition
		if req.Version >= 13 {
			t, unknown = n.meta.byID[ft.TopicId], errUnknownTopicID
		} else {
			t = n.meta.byName[ft.Topic]
		}
		for pi := range ft.Partitions {
			fp := &ft.Partitions[pi]
			pr := &tr.Partitions[pi]
			pr.SetDefaults()
			pr.PartitionIndex = fp.Partition
			pr.HighWatermark, pr.Records = -1, []byte{}
			fail := func(code int16) { pr.ErrorCode, hasError = code, true }
			if resp.ErrorCode != errNone {
				continue
			}
			if t == nil {
				fail(unknown)
				continue
			}
			if fp.Partition < 0 || int(fp.Partition) >= len(t.parts) {
				fail(errUnknownTopicOrPartition)
				continue
			}
			p := t.parts[fp.Partition]
			if p.failed {
				fail(errKafkaStorageError)
				continue
			}
			pr.HighWatermark, pr.LastStableOffset, pr.LogStartOffset = p.hw, p.hw, p.log.Start()
			if code := p.checkEpoch(fp.CurrentLeaderEpoch); code != errNone {
				fail(code)
				continue
			}
			if fp.FetchOffset > p.log.End() && p.r.multi && !endConfirmed {
				fail(errNotLeaderOrFollower) // see handleFetch: not proven to be the current log
				continue
			}
			if fp.FetchOffset < p.log.Start() || fp.FetchOffset > p.log.End() {
				fail(errOffsetOutOfRange)
				continue
			}
			if req.Version >= 12 && fp.LastFetchedEpoch >= 0 {
				// KIP-320 truncation detection: if the log the client read from
				// has diverged from this one, say where the client's epoch ended.
				epoch, end := p.log.EndOffsetFor(fp.LastFetchedEpoch)
				if end < fp.FetchOffset || epoch < fp.LastFetchedEpoch {
					pr.DivergingEpoch.Epoch, pr.DivergingEpoch.EndOffset = epoch, end
					hasError = true // answer now; there is nothing to wait for
					continue
				}
			}
			watched = append(watched, p)
			limit := min(int(fp.PartitionMaxBytes), remaining)
			if limit <= 0 && size > 0 {
				continue
			}
			data, err := p.log.Read(fp.FetchOffset, max(limit, 1), p.hw)
			if err != nil {
				if errors.Is(err, storage.ErrOutOfRange) {
					fail(errOffsetOutOfRange)
				} else {
					n.logf("fetch %s-%d at %d: %v", t.name, p.index, fp.FetchOffset, err)
					fail(errKafkaStorageError)
				}
				continue
			}
			// Log.Read returns one batch even if it is over the limit, so that a
			// consumer can always progress. Only the first non-empty partition of a
			// response is entitled to that (KIP-74).
			if len(data) > limit && size > 0 {
				continue
			}
			if len(data) > 0 {
				pr.Records = data
				size += len(data)
				remaining -= len(data)
			}
		}
	}
	return resp, size, hasError, watched
}

// ---------------------------------------------------------------- ListOffsets

// Special timestamps of ListOffsets.
const (
	tsLatest        = -1
	tsEarliest      = -2
	tsMaxTimestamp  = -3 // v7+: the record with the largest timestamp
	tsEarliestLocal = -4 // v8+: the start of the local log (no tiered storage: the log start)
)

func (n *Node) handleListOffsets(req *Request) {
	body := req.Body.(*kmsg.ListOffsetsRequest)
	resp := &kmsg.ListOffsetsResponse{}
	resp.SetDefaults()
	resp.Topics = make([]kmsg.ListOffsetsResponseListOffsetsTopicResponse, len(body.Topics))
	for ti := range body.Topics {
		lt := &body.Topics[ti]
		tr := &resp.Topics[ti]
		tr.Name = lt.Name
		tr.Partitions = make([]kmsg.ListOffsetsResponseListOffsetsPartitionResponse, len(lt.Partitions))
		t := n.meta.byName[lt.Name]
		for pi := range lt.Partitions {
			lp := &lt.Partitions[pi]
			pr := &tr.Partitions[pi]
			pr.SetDefaults()
			pr.PartitionIndex, pr.Timestamp, pr.Offset, pr.LeaderEpoch = lp.PartitionIndex, -1, -1, -1
			if t == nil || lp.PartitionIndex < 0 || int(lp.PartitionIndex) >= len(t.parts) {
				pr.ErrorCode = errUnknownTopicOrPartition
				continue
			}
			p := t.parts[lp.PartitionIndex]
			if p.failed {
				pr.ErrorCode = errKafkaStorageError
				continue
			}
			if code := p.checkEpoch(lp.CurrentLeaderEpoch); code != errNone {
				pr.ErrorCode = code
				continue
			}
			var err error
			switch ts := lp.Timestamp; {
			case ts == tsLatest:
				pr.Offset, pr.LeaderEpoch = p.hw, p.epoch
			case ts == tsEarliest, ts == tsEarliestLocal && req.Version >= 8:
				pr.Offset = p.log.Start()
				pr.LeaderEpoch = p.log.EpochAt(pr.Offset)
			case ts == tsMaxTimestamp && req.Version >= 7:
				var found bool
				var maxTs, off int64
				if maxTs, off, found, err = p.log.MaxTimestamp(); found && err == nil && off < p.hw {
					pr.Timestamp, pr.Offset, pr.LeaderEpoch = maxTs, off, p.log.EpochAt(off)
				}
			case ts >= 0:
				var found bool
				var at, off int64
				if off, at, found, err = p.log.OffsetForTimestamp(ts, p.hw); found && err == nil {
					pr.Timestamp, pr.Offset, pr.LeaderEpoch = at, off, p.log.EpochAt(off)
				}
			default:
				pr.ErrorCode = errInvalidRequest
			}
			if err != nil {
				n.logf("list offsets %s-%d: %v", t.name, p.index, err)
				pr.ErrorCode, pr.Timestamp, pr.Offset, pr.LeaderEpoch = errKafkaStorageError, -1, -1, -1
			}
		}
	}
	n.reply(req, resp)
}
