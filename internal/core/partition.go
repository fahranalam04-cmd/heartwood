package core

import (
	"encoding/hex"
	"fmt"

	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/internal/storage"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// partition is this node's replica of one partition: its log plus the replication
// state around it (raft.go). With one voter the replica is its own quorum: it leads
// from the moment it is opened, in a new epoch each time, and its commit point is
// wherever its own log is durable. With more, the commit point is wherever a
// quorum's logs are durable (DESIGN.md 6.2); nothing that waits on the high
// watermark knows the difference.
type partition struct {
	n       *Node
	topic   *topic // nil for the metadata log
	index   int32
	dir     string
	log     *storage.Log
	r       raftState
	epoch   int32 // the current term: the leader epoch clients see
	hw      int64 // high watermark: everything below is committed
	failed  bool  // the disk failed under this partition; it answers KAFKA_STORAGE_ERROR
	deleted bool
	dirty   bool

	produceWaits []*produceWait // acknowledgements waiting for durability or commit, by offset
	fetchWaits   []*pendingOp   // long-poll fetches watching this partition
	onCommit     func()         // run when the high watermark advances (the metadata log applies)

	// producers is the idempotent-producer table, derived from the log (producers.go).
	producers map[int64]*producerEntry

	// For partitions of the offsets topic (groups.go): callbacks waiting for a
	// coordinator record to commit, and each record key's latest offset.
	commitWaits []commitWait
	keyLatest   map[string]int64
	loaded      bool // the groups stored here have been replayed: this node coordinates them
}

// commitWait is a callback to run once everything up to offset last is committed.
type commitWait struct {
	last int64
	done func(code int16)
}

func partitionDir(id [16]byte, index int32) string {
	return fmt.Sprintf("topics/%s-%d", hex.EncodeToString(id[:]), index)
}

// openPartition opens (or creates) a partition's log and sets up its replication
// state: a single voter starts a new leader epoch at once, durably, before anything
// can be appended under it; a member of a larger group starts as a follower.
func (n *Node) openPartition(t *topic, index int32, dir string, cfg storage.Config) (*partition, error) {
	p := &partition{n: n, topic: t, index: index, dir: dir}
	p.r.keepHint = t == nil // the metadata group persists its commit point (DESIGN.md 6.3)
	l, err := storage.Open(n.fs, dir, cfg)
	if err != nil {
		return p, err
	}
	p.log = l
	if l.Recovered.TruncatedBytes > 0 {
		n.logf("recovery cut %d torn byte(s) from the tail of %s; log ends at %d", l.Recovered.TruncatedBytes, dir, l.End())
	}
	if err := p.initRaft(); err != nil {
		return p, err
	}
	return p, nil
}

// append adds one validated batch to the log. It is not yet durable or
// acknowledged: that happens in commit, at the end of the batch of events.
func (p *partition) append(batch []byte) (base, last int64, err error) {
	base, last, err = p.log.Append(batch)
	if err != nil {
		p.fail(err)
		return 0, 0, err
	}
	if h, herr := record.ParseHeader(batch); herr == nil {
		p.noteProducerBatch(h)
	}
	p.n.Stats.BatchesAppended++
	p.n.Stats.BytesAppended += uint64(len(batch))
	if !p.dirty {
		p.dirty = true
		p.n.dirty = append(p.n.dirty, p)
	}
	return base, last, nil
}

// durableEnd is the offset below which this replica's log is durable in the sense
// of the configured fsync policy.
func (p *partition) durableEnd() int64 {
	if p.n.cfg.Fsync == FsyncAlways {
		return p.log.Synced()
	}
	return p.log.End()
}

// commit is the partition's share of EndBatch.
func (p *partition) commit() {
	p.dirty = false
	if p.deleted || p.failed {
		return
	}
	leading := p.r.role == roleLeader
	if p.n.cfg.Fsync == FsyncAlways && !(p.n.cfg.TestPlantAckBeforeSync && !leading) {
		if err := p.log.Sync(); err != nil {
			p.fail(err)
			return
		}
		p.n.Stats.Syncs++
	} else if err := p.log.Flush(); err != nil {
		p.fail(err)
		return
	}
	if !leading {
		p.followerCommit()
		return
	}
	p.advance()
	if p.r.multi && p.r.role == roleLeader {
		p.replicate()
	}
}

// advance moves the leader's high watermark as far as the commit rule allows and
// completes whatever was waiting for that.
func (p *partition) advance() {
	if p.r.role != roleLeader {
		return
	}
	local := p.durableEnd()
	committed := local // one voter: its own durable log is the quorum
	becameReady := false
	if p.r.multi {
		var own bool
		committed, own = p.quorumCommit(local)
		if own && !p.r.ready {
			p.r.ready, becameReady = true, true
		}
	}
	if committed > p.hw {
		p.hw = committed
	}
	early := p.n.cfg.TestPlantAckBeforeQuorum
	kept := p.produceWaits[:0]
	for _, w := range p.produceWaits {
		reached := (w.acksAll && (w.last < p.hw || (early && w.last < local))) || (!w.acksAll && w.last < local)
		if reached {
			w.complete(errNone)
		} else if !w.done {
			kept = append(kept, w)
		}
	}
	clear(p.produceWaits[len(kept):])
	p.produceWaits = kept
	for len(p.commitWaits) > 0 && p.commitWaits[0].last < p.hw {
		w := p.commitWaits[0]
		p.commitWaits = p.commitWaits[1:]
		w.done(errNone)
	}
	p.committed()
	p.wakeFetchers()
	if becameReady {
		p.n.leaderReady(p)
	}
}

// reached reports whether an acknowledgement condition already holds for a batch
// ending at offset last: committed (acks=all) or durable on this node (acks=1).
func (p *partition) reached(last int64, acksAll bool) bool {
	if acksAll && !p.n.cfg.TestPlantAckBeforeQuorum {
		return last < p.hw
	}
	return last < p.durableEnd()
}

// wakeFetchers gives every long-poll fetch watching this partition another look.
func (p *partition) wakeFetchers() {
	if len(p.fetchWaits) == 0 {
		return
	}
	// Evaluating a fetch may finish it, which edits the list; work from a copy.
	waits := append([]*pendingOp(nil), p.fetchWaits...)
	for _, op := range waits {
		if !op.done {
			p.n.retryFetch(op, false)
		}
	}
}

// fail marks the partition unusable after a disk error. Nothing that was waiting
// is told it succeeded.
func (p *partition) fail(err error) {
	if p.failed {
		return
	}
	p.failed = true
	p.n.logf("partition %s failed: %v", p.name(), err)
	p.n.Failures = append(p.n.Failures, fmt.Sprintf("%s: %v", p.name(), err))
	if p.r.role == roleLeader && p.r.multi {
		p.becomeFollower(-1)
	}
	p.abortWaits(errKafkaStorageError)
}

// abortWaits completes every waiting acknowledgement with an error and lets
// parked fetches find out for themselves.
func (p *partition) abortWaits(code int16) {
	waits := p.produceWaits
	p.produceWaits = nil
	for _, w := range waits {
		w.complete(code)
	}
	commits := p.commitWaits
	p.commitWaits = nil
	if code == errNotLeaderOrFollower {
		code = errNotCoordinator // what a group request is told when its coordinator moved
	}
	for _, w := range commits {
		w.done(code)
	}
	p.wakeFetchers()
}

// checkEpoch says whether this replica may serve a request for the partition: it
// must be the leader, and a client that names the epoch it believes current is
// told if it is behind or ahead of the broker (leader-epoch fencing, KIP-320).
func (p *partition) checkEpoch(clientEpoch int32) int16 {
	switch {
	case p.r.role != roleLeader:
		return errNotLeaderOrFollower
	case clientEpoch < 0:
		return errNone
	case clientEpoch < p.epoch:
		return errFencedLeaderEpoch
	case clientEpoch > p.epoch:
		return errUnknownLeaderEpoch
	}
	return errNone
}

// ---------------------------------------------------------------- parked requests

// pendingOp is a request whose response is waiting for something: a produce for
// its batches to be durable or committed, a fetch for data or its deadline. A
// connection may have several: clients pipeline requests, and the host submits them
// in the order they arrived without waiting for earlier answers (which is what lets
// one sync cover several produce requests of one producer). The core handles them
// in that order; the host puts the answers back into it.
type pendingOp struct {
	n     *Node
	req   *Request
	done  bool
	timer *timer

	produce *kmsg.ProduceResponse
	waiting int

	fetch    *kmsg.FetchRequest
	watching []*partition // partitions whose fetchWaits lists hold this operation
	// endConfirmed: this node's leadership has been confirmed since the fetch
	// arrived, or the fetch asked for nothing beyond the end of a log (handleFetch).
	endConfirmed bool
}

// cancel marks the operation finished and removes every reference to it, so a
// long-poll fetch over idle partitions leaves nothing behind when it ends.
func (op *pendingOp) cancel() {
	op.done = true
	if op.timer != nil {
		op.timer.cancelled = true
	}
	for _, p := range op.watching {
		for i, x := range p.fetchWaits {
			if x == op {
				p.fetchWaits = append(p.fetchWaits[:i], p.fetchWaits[i+1:]...)
				break
			}
		}
	}
	op.watching = nil
}

// watch registers a parked fetch on a partition, once.
func (op *pendingOp) watch(p *partition) {
	for _, x := range op.watching {
		if x == p {
			return
		}
	}
	op.watching = append(op.watching, p)
	p.fetchWaits = append(p.fetchWaits, op)
}

// park registers the operation as its connection's outstanding request, with a
// deadline after which onTimeout runs.
func (n *Node) park(op *pendingOp, timeoutMs int64, onTimeout func()) {
	n.hold(op)
	op.timer = n.schedule(timeoutMs*Millisecond, func() {
		if !op.done {
			onTimeout()
		}
	})
}

// finish answers a parked (or never parked) operation exactly once.
func (n *Node) finish(op *pendingOp, body kmsg.Message) {
	if op.done {
		return
	}
	op.cancel()
	n.drop(op)
	n.reply(op.req, body)
}

// produceWait is one partition's share of a produce request that is waiting for
// an acknowledgement condition.
type produceWait struct {
	op      *pendingOp
	last    int64 // last offset of the appended batch
	acksAll bool  // wait for the high watermark; otherwise for local durability
	out     *kmsg.ProduceResponsePartitionProduceResponse
	done    bool
}

func (w *produceWait) complete(code int16) {
	if w.done {
		return
	}
	w.done = true
	if code != errNone {
		w.out.ErrorCode = code
		w.out.BaseOffset = -1
	}
	w.op.waiting--
	if w.op.waiting == 0 {
		w.op.n.finish(w.op, w.op.produce)
	}
}
