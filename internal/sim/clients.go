package sim

import (
	"fmt"

	"github.com/fahranalam04-cmd/heartwood/internal/core"
	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// Simulated clients. Each is a small state machine with at most one request
// outstanding, on a connection of its own; a request that gets no answer within
// its timeout has an unknown outcome and its connection is abandoned. They speak
// in the request values the real server decodes, at fixed versions the broker
// serves.

const (
	keyProduce         int16 = 0
	keyFetch           int16 = 1
	keyMetadata        int16 = 3
	keyOffsetCommit    int16 = 8
	keyOffsetFetch     int16 = 9
	keyFindCoordinator int16 = 10
	keyCreateTopics    int16 = 19
	keyInitProducerID  int16 = 22

	errNone               int16 = 0
	errOffsetOutOfRange   int16 = 1
	errTopicAlreadyExists int16 = 36
	errOutOfOrderSequence int16 = 45
	errInvalidProdEpoch   int16 = 47
	errUnknownProducerID  int16 = 59

	requestTimeoutMs = 800
)

type client interface {
	begin(delayMs int64)
	response(corr int32, body kmsg.Message)
	timer(token int)
	idle() bool
	awaiting() (int32, core.ConnID)
}

// base is what every client shares: one outstanding request and one timer.
type base struct {
	w      *World
	id     int
	corr   int32 // the request awaited; 0 if none
	conn   core.ConnID
	node   int
	token  int
	onBody func(body kmsg.Message) // nil body: the request timed out
	wake   func()
	// patience is how long this client waits for an answer; 0 means requestTimeoutMs.
	patience int64
	op       int // the operation awaited, as an index into World.ops plus one (tracing only)
}

func (c *base) idle() bool { return c.corr == 0 }

// send issues a request to a node. then is called with the response, or with nil
// if none arrives in time.
func (c *base) send(node int, key, version int16, body kmsg.Message, then func(kmsg.Message)) {
	w := c.w
	c.corr, c.conn, c.node, c.onBody = w.nextCorr, w.nextConn, node, then
	w.nextCorr++
	w.nextConn++
	req := &core.Request{Conn: c.conn, Key: key, Version: version, CorrelationID: c.corr, ClientID: fmt.Sprintf("sim-%d", c.id), Body: body}
	if w.tracing {
		c.op = w.opBegin(c.id, key, node, body)
	}
	if !w.lose() {
		w.after(w.netDelay(), &event{kind: evRequest, node: node, req: req, client: c.id, corr: c.corr})
	} else {
		w.res.Stats.Dropped++
	}
	c.token++
	patience := c.patience
	if patience == 0 {
		patience = requestTimeoutMs
	}
	w.after(patience, &event{kind: evClient, client: c.id, token: c.token})
}

// sleep calls then after a pause.
func (c *base) sleep(delayMs int64, then func()) {
	c.token++
	c.wake = then
	c.w.after(delayMs, &event{kind: evClient, client: c.id, token: c.token})
}

func (c *base) response(corr int32, body kmsg.Message) {
	if corr != c.corr || c.corr == 0 {
		return // an answer to a request that was given up on
	}
	c.corr = 0
	c.token++ // cancels the timeout
	if c.w.tracing {
		c.w.opEnd(c.op, body)
	}
	then := c.onBody
	c.onBody = nil
	then(body)
}

func (c *base) timer(token int) {
	if token != c.token {
		return
	}
	if c.corr != 0 {
		// Timed out: the outcome is unknown and the connection is abandoned.
		c.w.after(0, &event{kind: evConnClosed, node: c.node, conn: c.conn})
		c.corr = 0
		if c.w.tracing {
			c.w.opEnd(c.op, nil)
		}
		then := c.onBody
		c.onBody = nil
		then(nil)
		return
	}
	if wake := c.wake; wake != nil {
		c.wake = nil
		wake()
	}
}

func (w *World) respond(o core.Output) {
	if w.lose() {
		w.res.Stats.Dropped++
		return
	}
	// The connection id is unique per request; find the client that is waiting on it.
	for i, c := range w.clients {
		if corr, conn := c.awaiting(); corr == o.CorrelationID && conn == o.Conn {
			w.after(w.netDelay(), &event{kind: evResponse, client: i, corr: o.CorrelationID, body: o.Body})
			return
		}
	}
}

func (w *World) respondClosed(conn core.ConnID) {}

func (c *base) awaiting() (int32, core.ConnID) { return c.corr, c.conn }

func (w *World) randomNode() int { return w.rnd.IntN(len(w.nodes)) }

// leaderOf asks a node for metadata and reports the leader of a partition of the
// data topic as a node index, or -1.
func (c *base) leaderOf(partition int32, then func(leader int)) {
	req := &kmsg.MetadataRequest{}
	req.SetDefaults()
	req.Topics = nil // every topic
	c.send(c.w.randomNode(), keyMetadata, 12, req, func(body kmsg.Message) {
		leader := -1
		if resp, ok := body.(*kmsg.MetadataResponse); ok {
			for _, t := range resp.Topics {
				if t.Name == nil || *t.Name != dataTopic || t.ErrorCode != errNone {
					continue
				}
				for _, p := range t.Partitions {
					if p.PartitionIndex == partition && p.ErrorCode == errNone && p.LeaderId >= 1 {
						leader = int(p.LeaderId) - 1
					}
				}
			}
		}
		then(leader)
	})
}

func (w *World) setupClients() {
	add := func(c client) { w.clients = append(w.clients, c) }
	a := &admin{base: base{w: w, id: len(w.clients)}}
	add(a)
	for i := 0; i < w.prof.Producers; i++ {
		p := &producer{base: base{w: w, id: len(w.clients)}, partition: int32(i) % w.prof.Partitions, leader: -1, pid: -1,
			idempotent: i%3 != 2, acks: -1}
		if !p.idempotent && i%2 == 1 {
			p.acks = 1
		}
		add(p)
	}
	for p := int32(0); p < w.prof.Partitions; p++ {
		add(&fetcher{base: base{w: w, id: len(w.clients)}, partition: p, leader: -1})
	}
	for i := 0; i < w.prof.Committers; i++ {
		// A committer gives up on a silent coordinator quickly and looks for the new
		// one, and a hunter reads its key from every node all the while: together
		// they are what can catch a deposed coordinator answering from memory.
		c := &committer{base: base{w: w, id: len(w.clients), patience: 150}, group: fmt.Sprintf("sim-group-%d", i), partition: int32(i) % w.prof.Partitions, coord: -1}
		add(c)
		add(&hunter{base: base{w: w, id: len(w.clients), patience: 150}, of: c})
	}
	for i, c := range w.clients {
		c.begin(int64(1 + i)) // staggered starts
	}
}

// ---------------------------------------------------------------- admin

// admin creates the data topic through whichever node is the controller.
type admin struct{ base }

func (a *admin) begin(delayMs int64) { a.sleep(delayMs, a.step) }

// idle: the admin is not done until it has been told the topic exists.
func (a *admin) idle() bool { return a.corr == 0 && a.w.topicOK }

func (a *admin) step() {
	// It keeps asking after the faults have stopped: under heavy faults every answer
	// to CreateTopics can be lost although the topic was created, and the other
	// clients wait for the admin's word, not for the topic.
	if a.w.topicOK {
		return
	}
	req := &kmsg.MetadataRequest{}
	req.SetDefaults()
	req.Topics = nil
	a.send(a.w.randomNode(), keyMetadata, 12, req, func(body kmsg.Message) {
		resp, ok := body.(*kmsg.MetadataResponse)
		if !ok || resp.ControllerId < 1 {
			a.sleep(30, a.step)
			return
		}
		ct := &kmsg.CreateTopicsRequest{}
		ct.SetDefaults()
		ct.TimeoutMs = 600
		ct.Topics = []kmsg.CreateTopicsRequestCreatableTopic{{Name: dataTopic, NumPartitions: a.w.prof.Partitions, ReplicationFactor: -1}}
		a.send(int(resp.ControllerId)-1, keyCreateTopics, 5, ct, func(body kmsg.Message) {
			if r, ok := body.(*kmsg.CreateTopicsResponse); ok && len(r.Topics) == 1 &&
				(r.Topics[0].ErrorCode == errNone || r.Topics[0].ErrorCode == errTopicAlreadyExists) {
				a.w.topicOK = true
				return
			}
			a.sleep(30, a.step)
		})
	})
}

// ---------------------------------------------------------------- producer

// producer appends batches to one partition, one at a time, retrying the same
// batch until it gets a definite answer. An idempotent producer numbers its
// batches; a batch retried after a lost answer must then not be stored twice.
type producer struct {
	base
	partition  int32
	idempotent bool
	acks       int16
	leader     int
	pid        int64
	seq        int32
	batch      []byte
	ids        []string
	firstSent  int64
	made       int
}

func (p *producer) begin(delayMs int64) { p.sleep(delayMs, p.step) }

func (p *producer) step() {
	w := p.w
	switch {
	case !w.topicOK:
		if !w.healing {
			p.sleep(40, p.step)
		}
	case w.healing && p.batch == nil:
		// Nothing in hand and the run is ending.
	case p.leader < 0:
		p.leaderOf(p.partition, func(leader int) {
			p.leader = leader
			if leader < 0 {
				p.sleep(25, p.step)
				return
			}
			p.step()
		})
	case p.idempotent && p.pid < 0:
		req := &kmsg.InitProducerIdRequest{}
		req.SetDefaults()
		req.TransactionalId, req.ProducerId, req.ProducerEpoch = nil, -1, -1
		p.send(w.randomNode(), keyInitProducerID, 4, req, func(body kmsg.Message) {
			if r, ok := body.(*kmsg.InitProducerIdResponse); ok && r.ErrorCode == errNone {
				p.pid, p.seq = r.ProducerId, 0
				p.step()
				return
			}
			p.sleep(25, p.step)
		})
	default:
		if p.batch == nil {
			n := 1 + w.rnd.IntN(3)
			recs := make([]record.SimpleRecord, n)
			p.ids = make([]string, n)
			for i := range recs {
				p.ids[i] = fmt.Sprintf("c%d-%d", p.id, p.made)
				p.made++
				recs[i] = record.SimpleRecord{Key: []byte(p.ids[i]), Value: make([]byte, 20+w.rnd.IntN(200))}
			}
			p.batch = record.Build(w.time().Wall, false, recs)
			if p.idempotent {
				record.SetProducer(p.batch, p.pid, 0, p.seq)
			}
			p.firstSent = w.now
			w.hist.sent(p.partition, p.ids, p.idempotent)
		}
		req := &kmsg.ProduceRequest{}
		req.SetDefaults()
		req.Acks, req.TimeoutMs = p.acks, 500
		// The broker stamps the offset into the batch it is given; send a copy, so a
		// retry carries the bytes the client built.
		req.TopicData = []kmsg.ProduceRequestTopicProduceData{{Name: dataTopic,
			PartitionData: []kmsg.ProduceRequestPartitionProduceData{{Index: p.partition, Records: append([]byte(nil), p.batch...)}}}}
		p.send(p.leader, keyProduce, 9, req, p.produced)
	}
}

func (p *producer) produced(body kmsg.Message) {
	w := p.w
	resp, ok := body.(*kmsg.ProduceResponse)
	if !ok || len(resp.Responses) != 1 || len(resp.Responses[0].PartitionResponses) != 1 {
		// No answer: the batch may or may not be in the log. Find the leader again
		// and send the same batch.
		w.res.Stats.ProduceUnknown++
		p.leader = -1
		p.sleep(10+int64(w.rnd.IntN(30)), p.step)
		return
	}
	pr := resp.Responses[0].PartitionResponses[0]
	switch pr.ErrorCode {
	case errNone:
		w.res.Stats.ProduceAcked++
		w.res.Stats.RecordsAcked += len(p.ids)
		w.hist.acked(ack{client: p.id, partition: p.partition, base: pr.BaseOffset, ids: p.ids, all: p.acks == -1,
			idempotent: p.idempotent, sent: p.firstSent, acked: w.now, event: w.res.Stats.Events})
		p.seq += int32(len(p.ids))
		p.batch, p.ids = nil, nil
		p.sleep(1+int64(w.rnd.IntN(25)), p.step)
	case errOutOfOrderSequence, errInvalidProdEpoch, errUnknownProducerID:
		if p.idempotent {
			// This producer never sends a batch before the previous one is
			// acknowledged, so the broker can only see a gap in its sequence numbers
			// if it lost a batch it acknowledged.
			w.violate("3: idempotent producer %d (id %d) at sequence %d of partition %d was refused with error %d: the log has lost one of its acknowledged batches",
				p.id, p.pid, p.seq, p.partition, pr.ErrorCode)
			p.pid, p.batch, p.ids = -1, nil, nil
		}
		p.sleep(20, p.step)
	default:
		// A retriable refusal (not the leader, timed out, ...): the batch may or may
		// not be in the log. Same batch again, after finding the leader.
		p.leader = -1
		p.sleep(10+int64(w.rnd.IntN(30)), p.step)
	}
}

// ---------------------------------------------------------------- fetcher

// fetcher reads a partition from the start as a consumer would, and remembers what
// it saw at each offset. Fetch only ever returns committed records, so nothing it
// sees may later change or vanish.
type fetcher struct {
	base
	partition int32
	leader    int
	pos       int64
	final     bool // the read-back at the end of a run
	done      bool
	upTo      int64
}

func (f *fetcher) begin(delayMs int64) { f.sleep(delayMs, f.step) }

func (f *fetcher) step() {
	w := f.w
	switch {
	case f.done || (w.healing && !f.final):
	case !w.topicOK:
		f.sleep(40, f.step)
	case f.final && f.pos >= f.upTo:
		f.done = true
	case f.leader < 0:
		f.leaderOf(f.partition, func(leader int) {
			f.leader = leader
			if leader < 0 {
				f.sleep(25, f.step)
				return
			}
			f.step()
		})
	default:
		req := &kmsg.FetchRequest{}
		req.SetDefaults()
		req.ReplicaId, req.MaxWaitMs, req.MinBytes, req.MaxBytes = -1, 100, 1, 1<<20
		req.Topics = []kmsg.FetchRequestFetchTopic{{Topic: dataTopic, Partitions: []kmsg.FetchRequestFetchPartition{{
			Partition: f.partition, CurrentLeaderEpoch: -1, FetchOffset: f.pos, LastFetchedEpoch: -1, LogStartOffset: -1, PartitionMaxBytes: 1 << 20}}}}
		f.send(f.leader, keyFetch, 11, req, f.fetched)
	}
}

func (f *fetcher) fetched(body kmsg.Message) {
	w := f.w
	resp, ok := body.(*kmsg.FetchResponse)
	if !ok || len(resp.Responses) != 1 || len(resp.Responses[0].Partitions) != 1 {
		f.leader = -1
		f.sleep(10+int64(w.rnd.IntN(30)), f.step)
		return
	}
	pd := resp.Responses[0].Partitions[0]
	switch pd.ErrorCode {
	case errNone:
		w.res.Stats.Fetches++
		for rest := pd.Records; len(rest) > 0; {
			h, err := record.ParseHeader(rest)
			if err != nil || h.Size() > len(rest) {
				w.violate("2: partition %d: a fetch at offset %d returned bytes that are not record batches", f.partition, f.pos)
				break
			}
			batch := rest[:h.Size()]
			rest = rest[h.Size():]
			if h.LastOffset() < f.pos {
				continue
			}
			if h.BaseOffset > f.pos {
				w.violate("2: partition %d: a fetch at offset %d returned a batch starting at %d: a gap", f.partition, f.pos, h.BaseOffset)
			}
			record.EachRecord(batch, func(r record.Record) bool {
				w.hist.read(f.partition, h.BaseOffset+int64(r.OffsetDelta), string(r.Key), f.final, w)
				return true
			})
			f.pos = h.NextOffset()
		}
		f.sleep(1+int64(w.rnd.IntN(10)), f.step)
	case errOffsetOutOfRange:
		// Everything this reader has consumed was committed, so every later leader's
		// log reaches at least this far.
		w.violate("1: partition %d: a reader at offset %d was told the offset is out of range: committed records are gone", f.partition, f.pos)
		f.done = true
	default:
		f.leader = -1
		f.sleep(10+int64(w.rnd.IntN(30)), f.step)
	}
}

// ---------------------------------------------------------------- committer

// committer commits ever larger offsets for one (group, topic, partition) key, as
// a consumer with manual assignment does, and reads them back. The value read
// must be at least the largest whose commit was acknowledged before the read was
// sent, and never one that was not sent.
type committer struct {
	base
	group     string
	partition int32
	coord     int
	maxSent   int64
	maxAcked  int64
	ops       int
	final     bool // the run is over: read the offset back once more
	checked   bool
}

func (c *committer) begin(delayMs int64) { c.sleep(delayMs, c.step) }

func (c *committer) step() {
	w := c.w
	switch {
	case c.checked || (w.healing && !c.final):
	case !w.topicOK:
		c.checked = c.final
		if !c.final {
			c.sleep(40, c.step)
		}
	case c.coord < 0:
		req := &kmsg.FindCoordinatorRequest{}
		req.SetDefaults()
		req.Key, req.KeyType = c.group, 0
		c.send(w.randomNode(), keyFindCoordinator, 3, req, func(body kmsg.Message) {
			if r, ok := body.(*kmsg.FindCoordinatorResponse); ok && r.ErrorCode == errNone && r.NodeId >= 1 {
				c.coord = int(r.NodeId) - 1
				c.step()
				return
			}
			c.sleep(30, c.step)
		})
	case c.final || c.ops%3 == 2:
		c.ops++
		floor := c.maxAcked
		req := &kmsg.OffsetFetchRequest{}
		req.SetDefaults()
		req.GroupId = c.group
		req.Topics = []kmsg.OffsetFetchRequestTopic{{Name: dataTopic, PartitionIndexes: []int32{c.partition}}}
		// Half of the reads go to whichever node the client last heard was the
		// coordinator, the other half to any node at all, as a client with stale
		// metadata would: a node that is not (or is no longer) the coordinator must
		// say so and not answer from what it remembers.
		target, stray := c.coord, false
		if !c.final && w.rnd.IntN(2) == 0 {
			target, stray = w.randomNode(), true
		}
		c.send(target, keyOffsetFetch, 7, req, func(body kmsg.Message) {
			r, ok := body.(*kmsg.OffsetFetchResponse)
			if !ok || r.ErrorCode != errNone || len(r.Topics) != 1 || len(r.Topics[0].Partitions) != 1 || r.Topics[0].Partitions[0].ErrorCode != errNone {
				if !stray {
					c.coord = -1
				}
				c.sleep(10+int64(w.rnd.IntN(30)), c.step)
				return
			}
			w.res.Stats.OffsetFetches++
			got := r.Topics[0].Partitions[0].CommittedOffset
			if got < 0 {
				got = 0 // nothing committed
			}
			w.debugf("%s: node %d answers a read with %d (floor %d)", c.group, c.node+1, got, floor)
			switch {
			case got < floor:
				w.violate("4: group %s: the committed offset read back is %d, but %d was acknowledged before the read was sent", c.group, got, floor)
			case got > c.maxSent:
				w.violate("4: group %s: the committed offset read back is %d, but nothing above %d was ever sent", c.group, got, c.maxSent)
			}
			if c.final {
				c.checked = true
				return
			}
			c.sleep(1+int64(w.rnd.IntN(20)), c.step)
		})
	default:
		c.ops++
		c.maxSent++
		value := c.maxSent
		req := &kmsg.OffsetCommitRequest{}
		req.SetDefaults()
		req.GroupId, req.GenerationIdOrMemberEpoch, req.MemberId = c.group, -1, ""
		req.Topics = []kmsg.OffsetCommitRequestTopic{{Name: dataTopic, Partitions: []kmsg.OffsetCommitRequestPartition{{
			PartitionIndex: c.partition, CommittedOffset: value, CommittedLeaderEpoch: -1}}}}
		w.debugf("%s: commit %d sent to node %d", c.group, value, c.coord+1)
		c.send(c.coord, keyOffsetCommit, 8, req, func(body kmsg.Message) {
			r, ok := body.(*kmsg.OffsetCommitResponse)
			if !ok {
				w.debugf("%s: commit %d got no answer", c.group, value)
			} else if len(r.Topics) == 1 && len(r.Topics[0].Partitions) == 1 && r.Topics[0].Partitions[0].ErrorCode != errNone {
				w.debugf("%s: commit %d refused with error %d", c.group, value, r.Topics[0].Partitions[0].ErrorCode)
			}
			if ok && len(r.Topics) == 1 && len(r.Topics[0].Partitions) == 1 && r.Topics[0].Partitions[0].ErrorCode == errNone {
				w.res.Stats.CommitsAcked++
				c.maxAcked = max(c.maxAcked, value)
				w.debugf("%s: commit %d acknowledged by node %d", c.group, value, c.node+1)
				c.sleep(1+int64(w.rnd.IntN(20)), c.step)
				return
			}
			c.coord = -1
			c.sleep(10+int64(w.rnd.IntN(30)), c.step)
		})
	}
}

// idle: a producer with a batch in hand is still working, even between attempts;
// the run is not over until the batch has a definite answer.
func (p *producer) idle() bool { return p.corr == 0 && p.batch == nil }

// ---------------------------------------------------------------- hunter

// hunter reads one committer's key over and over, from every node in turn,
// whether or not that node is the coordinator. A node that is not must refuse; a
// node that was the coordinator a moment ago and has not noticed its successor is
// exactly the one that could answer with an offset older than one already
// acknowledged, and the read barrier (docs/DESIGN.md 6.5) is what stops it.
type hunter struct {
	base
	of   *committer
	next int
}

func (h *hunter) begin(delayMs int64) { h.sleep(delayMs, h.step) }

func (h *hunter) step() {
	w := h.w
	if w.healing {
		return
	}
	if !w.topicOK || h.of.maxAcked == 0 {
		h.sleep(40, h.step)
		return
	}
	c := h.of
	floor := c.maxAcked
	req := &kmsg.OffsetFetchRequest{}
	req.SetDefaults()
	req.GroupId = c.group
	req.Topics = []kmsg.OffsetFetchRequestTopic{{Name: dataTopic, PartitionIndexes: []int32{c.partition}}}
	h.next = (h.next + 1) % len(w.nodes)
	h.send(h.next, keyOffsetFetch, 7, req, func(body kmsg.Message) {
		r, ok := body.(*kmsg.OffsetFetchResponse)
		if ok && r.ErrorCode == errNone && len(r.Topics) == 1 && len(r.Topics[0].Partitions) == 1 && r.Topics[0].Partitions[0].ErrorCode == errNone {
			w.res.Stats.OffsetFetches++
			got := max(r.Topics[0].Partitions[0].CommittedOffset, 0)
			switch {
			case got < floor:
				w.violate("4: group %s: node %d answered a read with committed offset %d, but %d was acknowledged before the read was sent", c.group, h.node+1, got, floor)
			case got > c.maxSent:
				w.violate("4: group %s: node %d answered a read with committed offset %d, but nothing above %d was ever sent", c.group, h.node+1, got, c.maxSent)
			}
		}
		h.sleep(2+int64(w.rnd.IntN(8)), h.step)
	})
}
