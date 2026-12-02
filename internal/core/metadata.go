package core

import (
	"encoding/binary"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/fahranalam04-cmd/heartwood/internal/record"
	"github.com/fahranalam04-cmd/heartwood/internal/storage"
	"github.com/fahranalam04-cmd/heartwood/kmsg"
)

// Cluster metadata is a state machine fed by a log of records (DESIGN.md 5). A
// change is proposed by appending a record to the metadata log and takes effect
// only when that record is committed and applied here; the request that asked for
// the change is answered by the apply step. On start-up the log is replayed.

// Metadata record types. The record key is the type as an int16; the value is an
// int16 version followed by the message generated from protocol/internal.
const (
	recTopicCreated int16 = 1
	recTopicDeleted int16 = 2
	recProducerIDs  int16 = 3
	recCluster      int16 = 4
)

type topic struct {
	name     string
	id       [16]byte
	parts    []*partition
	configs  []kmsg.MetaTopicCreatedMetaTopicConfig // overrides, sorted by name
	logCfg   storage.Config
	numPart  int32
	internal bool // __consumer_offsets: written only by the broker
}

type metadata struct {
	topics  []*topic // in creation order: the order of everything observable
	byName  map[string]*topic
	byID    map[[16]byte]*topic
	applied int64 // the next metadata-log offset to apply
	waiting []metaWait
	// proposedIDs holds topic ids handed out but not yet applied, so two creations
	// in flight cannot share one.
	proposedIDs map[[16]byte]bool
	// nextProducerID is the first producer id no block has claimed yet.
	nextProducerID int64
	// Leader only: the end of the producer-id blocks proposed and not yet applied,
	// and whether a cluster-id record is in flight.
	proposedPIDs     int64
	proposingCluster bool
	// deletedDirs collects, during start-up replay, the directories of topics the
	// log says were deleted; they are removed once replay is done.
	deletedDirs []string
}

// metaWait is a proposal whose requester is waiting for the outcome.
type metaWait struct {
	offset int64
	done   func(code int16)
}

const metadataDir = "metadata"

func (n *Node) startMetadata() error {
	n.meta = metadata{byName: map[string]*topic{}, byID: map[[16]byte]*topic{}, proposedIDs: map[[16]byte]bool{}}
	cfg := n.cfg.Log
	cfg.RetentionBytes, cfg.RetentionMs = -1, -1 // the metadata log is never trimmed by retention
	p, err := n.openPartition(nil, 0, metadataDir, cfg)
	if err != nil {
		return fmt.Errorf("metadata log: %w", err)
	}
	n.metaPart = p
	// Phase 1: rebuild the image from the whole log without touching partition data.
	if err := n.applyUpTo(p.hw, false); err != nil {
		return err
	}
	// Phase 2: open the logs of the topics that survive.
	live := map[string]bool{}
	for _, t := range n.meta.topics {
		if err := n.openTopic(t, live); err != nil {
			return err
		}
	}
	// Phase 3: remove what a crash left behind. With one voter the image is
	// complete (the whole log is committed), so any directory it does not name is
	// an orphan: a deletion that was interrupted, or a topic whose record was never
	// made durable. With more voters the image may be stale, and a directory it
	// does not name may hold replicated data this node has acknowledged; only the
	// directories of topics the log says were deleted are removed (DESIGN.md 6.3).
	if len(n.voters) == 1 {
		names, err := n.fs.ReadDir("topics")
		if err != nil {
			return err
		}
		for _, name := range names {
			if !live["topics/"+name] {
				n.logf("removing orphaned partition directory topics/%s", name)
				if err := n.fs.RemoveAll("topics/" + name); err != nil {
					return err
				}
			}
		}
	} else {
		for _, dir := range n.meta.deletedDirs {
			if !live[dir] {
				if err := n.fs.RemoveAll(dir); err != nil {
					return err
				}
			}
		}
		if err := n.fs.SyncDir("topics"); err != nil {
			return err
		}
	}
	n.meta.deletedDirs = nil
	p.onCommit = func() {
		if err := n.applyUpTo(p.hw, true); err != nil {
			p.fail(err)
		}
	}
	if len(n.voters) == 1 {
		// Phase 4, one voter: this node is the coordinator of every group. Rebuild
		// them from the offsets topic, and name the cluster if it has no name yet.
		if t := n.meta.byName[offsetsTopicName]; t != nil {
			for _, op := range t.parts {
				if err := n.loadOffsetsPartition(op); err != nil {
					return fmt.Errorf("loading %s-%d: %w", offsetsTopicName, op.index, err)
				}
			}
		}
		n.proposeClusterID()
	}
	return nil
}

func (n *Node) openTopic(t *topic, live map[string]bool) error {
	t.parts = make([]*partition, t.numPart)
	for i := range t.parts {
		dir := partitionDir(t.id, int32(i))
		p, err := n.openPartition(t, int32(i), dir, t.logCfg)
		if err != nil {
			return fmt.Errorf("topic %s partition %d: %w", t.name, i, err)
		}
		t.parts[i] = p
		if live != nil {
			live[dir] = true
		}
	}
	return nil
}

// propose appends a metadata record. done is called with the outcome once the
// record has been committed and applied (or the append failed).
func (n *Node) propose(recType int16, msg kmsg.Message, done func(code int16)) {
	var w kmsg.Writer
	w.Int16(0) // record version
	msg.Encode(&w, 0)
	key := binary.BigEndian.AppendUint16(nil, uint16(recType))
	batch := record.Build(n.now.Wall, false, []record.SimpleRecord{{Key: key, Value: w.B}})
	if n.metaPart.failed {
		done(errKafkaStorageError)
		return
	}
	if !n.metaPart.isLeader() {
		done(errNotController)
		return
	}
	base, _, err := n.metaPart.append(batch)
	if err != nil {
		done(errKafkaStorageError)
		return
	}
	n.meta.waiting = append(n.meta.waiting, metaWait{base, done})
}

// applyUpTo applies every metadata record below upTo that has not been applied.
// live is false during start-up replay, when partition data is not touched.
func (n *Node) applyUpTo(upTo int64, live bool) error {
	m := &n.meta
	for m.applied < upTo {
		data, err := n.metaPart.log.Read(m.applied, 1<<20, upTo)
		if err != nil {
			return fmt.Errorf("reading metadata log at %d: %w", m.applied, err)
		}
		if data == nil {
			return fmt.Errorf("metadata log has nothing at offset %d below %d", m.applied, upTo)
		}
		for len(data) > 0 {
			h, err := record.ParseHeader(data)
			if err != nil {
				return fmt.Errorf("metadata log: %w", err)
			}
			batch := data[:h.Size()]
			data = data[h.Size():]
			err = record.EachRecord(batch, func(r record.Record) bool {
				offset := h.BaseOffset + int64(r.OffsetDelta)
				code := n.applyRecord(r, live)
				for len(m.waiting) > 0 && m.waiting[0].offset <= offset {
					w := m.waiting[0]
					m.waiting = m.waiting[1:]
					if w.offset == offset {
						w.done(code)
					}
				}
				return true
			})
			if err != nil {
				return fmt.Errorf("metadata log batch at %d: %w", h.BaseOffset, err)
			}
			m.applied = h.NextOffset()
		}
	}
	return nil
}

// applyRecord is the metadata state machine's transition function. It must be
// deterministic: every replica (M3) applies the same records in the same order.
func (n *Node) applyRecord(r record.Record, live bool) int16 {
	if len(r.Key) != 2 || len(r.Value) < 2 {
		n.logf("metadata log: skipping a record this build does not understand")
		return errUnknownServerError
	}
	recType := int16(binary.BigEndian.Uint16(r.Key))
	rd := kmsg.NewReader(r.Value[2:])
	version := int16(binary.BigEndian.Uint16(r.Value))
	switch recType {
	case recTopicCreated:
		var rec kmsg.MetaTopicCreated
		rec.Decode(rd, version)
		if rd.Err() != nil {
			return errUnknownServerError
		}
		delete(n.meta.proposedIDs, rec.TopicId)
		if n.meta.byName[rec.Name] != nil {
			return errTopicAlreadyExists // lost a race with an earlier record in the log
		}
		if n.meta.byID[rec.TopicId] != nil {
			// Two topics sharing an id would share a directory. newTopicID makes
			// this unreachable; the state machine refuses it regardless.
			n.logf("metadata log: topic %s reuses the id of %s; ignored", rec.Name, n.meta.byID[rec.TopicId].name)
			return errUnknownServerError
		}
		t := &topic{name: rec.Name, id: rec.TopicId, numPart: rec.NumPartitions, configs: rec.Configs}
		t.logCfg, _ = topicLogConfig(n.cfg.Log, rec.Configs)
		if t.internal = rec.Name == offsetsTopicName; t.internal {
			t.logCfg = offsetsLogConfig(n.cfg.Log)
		}
		n.meta.topics = append(n.meta.topics, t)
		n.meta.byName[t.name] = t
		n.meta.byID[t.id] = t
		if live {
			defer n.topicOpened(t)
			if err := n.openTopic(t, nil); err != nil {
				// The topic exists in metadata; partitions that could not be
				// opened answer KAFKA_STORAGE_ERROR.
				n.logf("creating topic %s: %v", t.name, err)
				for i, p := range t.parts {
					if p == nil {
						t.parts[i] = &partition{n: n, topic: t, index: int32(i), failed: true}
					} else if p.log == nil {
						p.failed = true
					}
				}
			}
		}
		return errNone
	case recProducerIDs:
		var rec kmsg.MetaProducerIds
		rec.Decode(rd, version)
		if rd.Err() != nil || rec.Count <= 0 {
			return errUnknownServerError
		}
		if rec.FirstProducerId < n.meta.nextProducerID {
			// The block overlaps one already handed out. One proposer at a time
			// makes this unreachable; the state machine refuses it regardless.
			return errUnknownServerError
		}
		n.meta.nextProducerID = rec.FirstProducerId + int64(rec.Count)
		if live && rec.NodeId == n.cfg.NodeID && rec.Boot == int64(n.boots) {
			// The block is this incarnation's and nobody else's.
			n.pids.next, n.pids.end, n.pids.asking = rec.FirstProducerId, n.meta.nextProducerID, false
			defer n.servePIDs()
		}
		return errNone
	case recCluster:
		var rec kmsg.MetaCluster
		rec.Decode(rd, version)
		if rd.Err() != nil || rec.ClusterId == "" {
			return errUnknownServerError
		}
		if n.clusterID == "" {
			n.clusterID = rec.ClusterId // the first such record names the cluster for good
		}
		return errNone
	case recTopicDeleted:
		var rec kmsg.MetaTopicDeleted
		rec.Decode(rd, version)
		if rd.Err() != nil {
			return errUnknownServerError
		}
		t := n.meta.byID[rec.TopicId]
		if t == nil {
			return errUnknownTopicID
		}
		delete(n.meta.byName, t.name)
		delete(n.meta.byID, t.id)
		for i, x := range n.meta.topics {
			if x == t {
				n.meta.topics = append(n.meta.topics[:i:i], n.meta.topics[i+1:]...)
				break
			}
		}
		if !live {
			for i := int32(0); i < t.numPart; i++ {
				n.meta.deletedDirs = append(n.meta.deletedDirs, partitionDir(t.id, i))
			}
		}
		if live {
			for _, p := range t.parts {
				p.deleted = true
				if p.r.timer != nil {
					p.r.timer.cancelled = true
				}
				if p.r.role == roleLeader && p.r.multi {
					p.becomeFollower(-1)
				}
				p.abortWaits(errUnknownTopicOrPartition)
				if p.log != nil {
					if err := p.log.Delete(); err != nil {
						n.logf("deleting %s-%d: %v", t.name, p.index, err)
					}
				}
			}
			if err := n.fs.SyncDir("topics"); err != nil {
				n.logf("deleting %s: %v", t.name, err)
			}
		}
		return errNone
	}
	n.logf("metadata log: unknown record type %d", recType)
	return errUnknownServerError
}

// ---------------------------------------------------------------- topic configs

// topicConfigDefs are the topic configurations Heartwood implements. A config it
// does not implement is rejected with INVALID_CONFIG, never silently accepted.
var topicConfigNames = []string{"cleanup.policy", "max.message.bytes", "retention.bytes", "retention.ms", "segment.bytes"}

// topicLogConfig applies topic overrides to the broker defaults.
func topicLogConfig(base storage.Config, overrides []kmsg.MetaTopicCreatedMetaTopicConfig) (storage.Config, error) {
	cfg := base
	for _, o := range overrides {
		num, numErr := strconv.ParseInt(strings.TrimSpace(o.Value), 10, 64)
		bad := func() (storage.Config, error) {
			return base, fmt.Errorf("invalid value %q for topic config %s", o.Value, o.Name)
		}
		switch o.Name {
		case "retention.ms":
			if numErr != nil || num < -1 {
				return bad()
			}
			cfg.RetentionMs = num
		case "retention.bytes":
			if numErr != nil || num < -1 {
				return bad()
			}
			cfg.RetentionBytes = num
		case "segment.bytes":
			if numErr != nil || num < 1024 || num > 1<<31-1 {
				return bad()
			}
			cfg.SegmentBytes = num
		case "max.message.bytes":
			if numErr != nil || num < 0 {
				return bad()
			}
		case "cleanup.policy":
			if o.Value != "delete" {
				return base, fmt.Errorf("cleanup.policy=%s is not supported (only delete)", o.Value)
			}
		default:
			return base, fmt.Errorf("unknown topic config %s", o.Name)
		}
	}
	return cfg, nil
}

// maxMessageBytes is the largest batch the topic accepts.
func (n *Node) maxMessageBytes(t *topic) int {
	for _, c := range t.configs {
		if c.Name == "max.message.bytes" {
			if v, err := strconv.Atoi(strings.TrimSpace(c.Value)); err == nil {
				return v
			}
		}
	}
	return n.cfg.MaxMessageBytes
}

// effectiveConfigs lists every implemented topic config with its value and
// whether it is a topic override, for CreateTopics and DescribeConfigs responses.
func (n *Node) effectiveConfigs(t *topic) []configEntry {
	values := map[string]string{
		"cleanup.policy":    "delete",
		"max.message.bytes": strconv.Itoa(n.cfg.MaxMessageBytes),
		"retention.bytes":   strconv.FormatInt(n.cfg.Log.RetentionBytes, 10),
		"retention.ms":      strconv.FormatInt(n.cfg.Log.RetentionMs, 10),
		"segment.bytes":     strconv.FormatInt(n.cfg.Log.SegmentBytes, 10),
	}
	overridden := map[string]bool{}
	for _, c := range t.configs {
		values[c.Name] = c.Value
		overridden[c.Name] = true
	}
	out := make([]configEntry, 0, len(topicConfigNames))
	for _, name := range topicConfigNames { // a sorted slice, not the map
		out = append(out, configEntry{name, values[name], overridden[name]})
	}
	return out
}

type configEntry struct {
	name, value string
	override    bool
}

func sortConfigs(c []kmsg.MetaTopicCreatedMetaTopicConfig) {
	sort.Slice(c, func(i, j int) bool { return c[i].Name < c[j].Name })
}

// validTopicName applies Kafka's rules for topic names.
func validTopicName(name string) bool {
	if name == "" || name == "." || name == ".." || len(name) > 249 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-'
		if !ok {
			return false
		}
	}
	return true
}

// topicOpened runs after a topic-created record has been applied live. With one
// voter the node already leads every partition; an offsets partition then has
// nothing to replay. With more, one replica per partition, the same on every node
// because it is computed from the topic id, stands for election at once so that a
// new topic does not wait out an election timeout.
func (n *Node) topicOpened(t *topic) {
	if t.name == offsetsTopicName {
		defer n.flushOffsetsWaiters(errNone)
	}
	for _, p := range t.parts {
		if p == nil || p.log == nil || p.failed {
			continue
		}
		if len(n.voters) == 1 {
			p.loaded = t.internal
			continue
		}
		first := (int(t.id[0])<<8 | int(t.id[1])) + int(p.index)
		if n.voters[first%len(n.voters)] == n.cfg.NodeID {
			p.electSoon()
		}
	}
}
