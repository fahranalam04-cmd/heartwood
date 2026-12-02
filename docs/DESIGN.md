# Heartwood design

This document covers the whole architecture across all five milestones. It was written
before the broker code. Sections describing later milestones are plans, and each says so;
the "Status" line under each heading records what exists today. When the code and this
document disagree, that is a bug in one of them and gets fixed, not explained away.

## 1. Goals and non-goals

Goals:

1. Unmodified Kafka clients and Apache Kafka's own tools work against it (gate G1).
2. A replicated, crash-safe log: an acknowledged `acks=all` record survives the loss of a
   minority of nodes and a crash of any node (gate G3).
3. The whole cluster can be run inside a deterministic simulator, where a seed fixes the
   entire execution, so rare interleavings of crashes, partitions and disk faults can be
   found and replayed (gate G3).
4. One static binary with no runtime dependencies.

Non-goals:

- Feature parity with Kafka. No Kafka Streams server side, share groups, tiered storage,
  quotas, ACLs, delegation tokens or KRaft-controller compatibility. ApiVersions
  advertises exactly what is implemented, so clients find out during the handshake, not
  half way through a workload.
- Cluster membership changes after bootstrap (adding or removing voters) and partition
  reassignment. A cluster's node set is fixed when it is formed.
- Beating Kafka on throughput. The target is "within the same order of magnitude on one
  node, much smaller and faster to start" (gate G4), reported whichever way it lands.

## 2. The central decision: a deterministic, event-driven core

Status: implemented for the single-node broker (M1). The simulator that exploits it is M3.

### 2.1 Shape

Everything that decides behaviour lives in `internal/core` and the packages it uses
(`internal/storage`, `internal/record`, `kmsg`). The core is a single-threaded state
machine with this surface:

```go
node := core.New(cfg, fs)               // the disk is injected; cfg.Seed seeds the randomness
node.Start(now)                         // recover logs, replay metadata
node.Handle(now, ev)                    // one input event; mutates state, buffers outputs
node.EndBatch(now)                      // group commit: fsync, advance commit points
outs := node.TakeOutputs()              // responses, peer messages, connection actions
next := node.NextDeadline()             // when the core next needs a Tick
```

Input events are plain values: a decoded client request on a connection, a connection
closing, a message from a peer node (M3), or a tick. Every event carries the current time.
Outputs are plain values too. The core never blocks, never starts a goroutine, never reads
a clock and never talks to a socket.

The four things a broker normally reaches out to the world for are behind interfaces:

| World     | In the core                                                        | Real server                    | Simulator / browser (M3, M5)        |
|-----------|--------------------------------------------------------------------|--------------------------------|-------------------------------------|
| Time      | `Now` on every event (monotonic ns and wall-clock ms); `NextDeadline()` | `time.Now`, one `time.Timer`  | virtual clock advanced by the event queue |
| Network   | request, response and peer-message values                          | TCP, one reader and one writer goroutine per connection | in-memory queues with seeded delay, drop, duplication, reordering, partitions |
| Disk      | `storage.FS` and `storage.File` (write, read, sync, truncate, rename, remove, sync-dir) | `os` files          | `memfs`: tracks synced versus unsynced bytes; a crash loses or tears the unsynced suffix |
| Randomness| `core.Rand` (a seeded PCG owned by the node)                       | seeded from `crypto/rand`      | seeded from the simulation seed     |

A host is a small loop around this. The real server (`internal/server`) is: read events
from a channel, call `Handle` for everything that is waiting, call `EndBatch` once, then
dispatch the outputs. The simulator will be: pop the next event from a priority queue
ordered by (virtual time, sequence number), deliver it to its node, push the outputs back
as future events.

### 2.2 The rules that make it deterministic

1. Core packages (`internal/core`, `internal/storage` except its one real-disk file,
   `internal/record`, `kmsg`) do not import `time`, `net`, `os`, `sync`, `math/rand`,
   `crypto/rand`, `runtime`, `context`, `log` or `unsafe`, and contain no `go` statement,
   no `select`, and no channel. A test (`internal/detlint`) parses the core packages and
   fails if any of this appears; a package that breaks every rule is its negative control.
2. No behaviour may depend on Go's map iteration order. Maps are used for lookup only;
   anything iterated (partitions, waiters, topics in a response) lives in a slice or is
   iterated through sorted keys. `detlint` flags every `range` over a map in the core
   unless the line carries a `// detlint:ordered` comment naming why order cannot leak.
3. All randomness (topic ids, election jitter in M3, member ids in M2) comes from the
   node's own seeded generator. Each start of a node is a new incarnation with its own
   stream: a boot counter, made durable before the stream is used, is mixed into the
   seed. Without that a restarted node replays its previous stream, which is how the
   determinism test found two topics sharing an id (`docs/BUILD_NOTES.md`, entry 1).
4. The proof is a test, not an argument: `core` runs a seeded workload (including
   restarts and torn-write crashes) twice on `memfs` and requires an identical hash over
   every output and every byte on disk. Go randomises map iteration per run, so hidden
   map-order dependence shows up as a mismatch; a handler made to range over a map behind
   a test-only flag is the negative control. M3 extends this to whole-cluster runs.

### 2.3 Alternatives considered

- **Goroutine per connection with locks around shared state** (the conventional Go
  design). Faster to write and uses all cores, but the schedule is chosen by the Go
  runtime and the OS, so a failure seen once cannot be replayed, and simulated time is
  impossible. Rejected: reproducible fault testing is the point of the project.
- **One actor (goroutine + mailbox) per partition.** Keeps some parallelism and each
  actor is deterministic in isolation, but the interleaving between actors is not, and
  cross-partition operations (a produce request touching several partitions, group
  offsets, transactions) need a second coordination layer.
- **Asynchronous disk I/O with completion events** (as TigerBeetle does). It lets the
  core keep working while an fsync is in flight. It also turns every storage call into a
  callback and multiplies the state space. Rejected for now in favour of synchronous disk
  calls with one fsync per batch of events (2.4); the cost is that the loop stalls for the
  duration of an fsync. If G4 shows that stall dominates, the fallback is a dedicated
  sync thread and a `SyncDone` event, which the event model already accommodates.

The price of the choice: the core uses one CPU. Work that is a pure function of its input
is done outside the core, on connection goroutines: frame reading, request decoding and
response encoding. A pure function cannot break determinism wherever it runs.

### 2.4 Batches of events and group commit

The host feeds the core every event that is ready, then calls `EndBatch`. Appends made
while handling those events are written to the file but not yet durable. `EndBatch` syncs
every dirty file once, then advances each partition's durable offset, then its high
watermark, then completes whatever was waiting on that (2.5). Under load many produce
requests share one fsync. That is group commit, and it falls out of the loop structure
with no extra machinery. The simulator chooses batch boundaries from its seed, so both
"one event per batch" and "many events per batch" get exercised.

Fsync policy (`--fsync`): `always` (default; nothing is acknowledged before it is synced),
`interval=<ms>` (sync on a timer; acknowledgements do not wait, as in Kafka's default) and
`never`. Under the last two a crash can lose acknowledged records on that node; in a
cluster the other replicas cover it, which is exactly Kafka's trade-off. The benchmark
(G4) compares like for like and says which policy each number used.

### 2.5 Requests complete on events, never inline

A handler never answers a write directly. It validates, appends, registers a *waiter* and
returns. The response is emitted later, when the condition the waiter names becomes true:

- Produce with `acks=all`: high watermark >= last offset of the appended batch.
- Produce with `acks=1`: the leader's own durable offset >= last offset.
- Produce with `acks=0`: no response at all; the connection is released immediately.
- Fetch (long poll): `min_bytes` available below the high watermark, or the deadline.
- Topic create and delete: the metadata command has been committed and applied.

There is one waiter mechanism (`core/waiters.go`) for all of these, with a deadline heap
for timeouts. In M1 the high watermark advances when the local log is durable, because a
single node is a quorum of one. In M3 it advances when Raft commits. No handler changes
between the two: that is the point of doing it this way from the start. Fetch never
returns data above the high watermark, in M1 as in M3.

Per-connection ordering: Kafka clients may pipeline requests and expect responses in
order. The host does not hand the core a connection's next request until the core has
emitted the response to the previous one (or a "no response" output for `acks=0`).

## 3. Wire protocol

Status: implemented (M1).

`internal/kgen` reads Apache Kafka's JSON message definitions, vendored unmodified from
tag 4.4.0 into `protocol/definitions/` (Apache-2.0; see `THIRD_PARTY.md`), and writes the
Go package `kmsg`: one struct per message and nested type, with `Encode`, `Decode` and
`SetDefaults`, for every valid version, including flexible versions, compact encodings,
tagged fields (known and unknown; unknown ones are retained and written back) and the
per-field `flexibleVersions` override in the request header. All 203 definition files are
generated, not only the ones the broker serves, so the property tests exercise every
feature the definition language has.

Heartwood's own formats (metadata commands, and later group records and Raft messages)
are defined in the same JSON language under `protocol/internal/` and go through the same
generator, so they get versioning, tagged fields and the round-trip tests for free. No
codec in the repository is written by hand.

Version policy: the set of (API key, min version, max version) the broker serves is one
table in `core/apis.go`, attached to the handlers themselves. The ApiVersions response,
the committed `protocol/SUPPORTED.md` table and the dispatch check are all derived from
it, and a test fails if they differ. A version is advertised only if its semantics are
implemented (for example leader-epoch fencing for Fetch v9+), and the minimum is the
lowest version any client in the matrix was captured sending to real Kafka
(`protocol/captures/`), so every advertised range is anchored to recorded traffic. Two
things that follow from this policy: ListOffsets stops at v8, because v9 and later ask
about tiered storage; and APIs only Kafka's own tools use are served at exactly the one
version those tools send. (One lesson from milestone 1 belongs here too: librdkafka
decides whether it may use LZ4 from whether FindCoordinator is advertised at all;
`docs/BUILD_NOTES.md`, entry 3.)

Fetch sessions (KIP-227) are not implemented: the broker always answers with session id 0,
which the protocol defines as "no session, send full requests", and every client handles.

Alternative considered: a reflection- or table-driven codec interpreting the schemas at
run time. Much less generated code, but slower, and errors surface at run time instead of
compile time. Generated straight-line code is also easier to read in a debugger.

## 4. Storage engine

Status: implemented (M1; compaction M2).

### 4.1 Layout

```
<data>/node                               cluster id, node id, boot counter
<data>/LOCK                               held (an OS lock) while a process owns the directory
<data>/metadata/                          the metadata log (same engine as a partition)
<data>/topics/<topic-id>-<partition>/
    00000000000000000000.log              record batches, Kafka format v2, as produced
    00000000000000000000.index            sparse offset index: (relative offset u32, position u32)
    00000000000000000000.timeindex        sparse time index: (max timestamp i64, relative offset u32)
    epochs                                leader-epoch table: (epoch, start offset) pairs
    hardstate                             current term and vote (M3; section 6)
```

Segment and index files use Kafka's own on-disk formats and naming, so Kafka's
`kafka-dump-log` tool can verify Heartwood's files; the matrix harness does this after
the Heartwood leg. Index files are written when a segment is sealed and on clean
shutdown; the active segment's indexes live in memory and are rebuilt by recovery.

A record batch is stored exactly as the client sent it, with only the base offset and the
partition leader epoch rewritten. Both fields sit outside the batch CRC by design of the
format, so no checksum is recomputed and no payload is decompressed.

### 4.2 Invariants

- I1. A segment is a sequence of whole batches. The base offsets strictly increase, and
  `batch[i+1].base > batch[i].last`.
- I2. Every batch in the log passed CRC-32C validation when it was appended.
- I3. Only the last segment (the active one) can contain bytes that were written but not
  synced. A segment is synced, with its indexes, before the next one is created.
- I4. `log start <= high watermark <= durable offset <= log end` when the fsync policy is
  `always` (otherwise `durable offset` is defined as `log end`).
- I5. The epoch table is strictly increasing in both epoch and start offset order, and no
  entry starts beyond the log end.
- I6. Index entries are advisory. A lookup uses them to find a starting position and then
  walks batch headers, so a missing index entry costs time, never correctness.
- I7. Every batch carries the epoch the epoch table gives for its offset. `Append` takes
  no epoch argument: it stamps the current one, and refuses to run before an epoch has
  been started.

### 4.3 Recovery

On open, sealed segments are trusted (I3) after a sanity check of their index files
(rebuilt by a scan if absent or inconsistent). The active segment is scanned from its
start: each batch must have a sane length, magic 2 and a correct CRC. The batch checksum
does not cover the base offset or the leader epoch (the format leaves them outside so a
broker can rewrite them), so those two are checked against what the log knows
independently: offsets must be contiguous (I1; merely increasing in a compacted log) and
the epoch must match the epoch table (I7). The scan stops at the first batch that fails,
the file is truncated there,
and the active segment's indexes are rebuilt from the scan. The epoch table is then cut
back to the log end (I5). A clean-shutdown marker skips the scan.

This keeps every batch that was fully written and synced, because a synced batch is
intact on disk, and removes anything torn or never completed. The G3 storage test checks
exactly that claim by cutting and corrupting files at random positions, and a deliberately
broken recovery (CRC check disabled behind a test-only flag) shows the test can fail.

The epoch table that recovery checks against is itself a file, so it carries a checksum
and is never trusted when missing or damaged: recovery then uses only the checks that
need no table and rebuilds the table from the batch headers. A rebuilt table has lost any
zero-width epochs (they left no batch behind), which in M3 can make a node under-report
its last term and lose an election, but cannot make it claim entries it lacks.

Directory entries: a new log's directory is made durable by syncing its parent, and the
simulated disk models this (an unsynced directory can vanish in a crash with everything
in it). Two things the simulated disk does *not* model, stated so they are not assumed
covered: a rename is treated as durable at once (the engine always syncs the directory
straight after), and on Windows the real disk cannot sync a directory at all, so the
durability of new entries and of atomic replaces there rests on NTFS behaviour that this
project has not tested. Linux is the platform the durability claims are made for.

Known limit: corruption *inside* synced data in the active segment (bit rot, not a torn
tail) cannot be told apart from a torn tail without a durable checkpoint, and is handled
the same way, by truncation. On a single node that silently loses whatever followed. In a
Raft group it is worse in principle: a replica that drops an entry it had acknowledged
can help elect a leader that lacks it. Most Raft implementations share this assumption
that synced data stays intact. The fix would be a recovery-point checkpoint plus refusing
to vote until re-synced from the leader. Not planned; written down so nobody assumes it.

### 4.4 Epochs, truncation and what Raft needs from the log

The log API is designed for Raft now, though M1 only exercises part of it:

```go
Append(batch) (base, last)              // leader path: assigns offsets, stamps the current epoch
AppendAt(batch)                         // follower path (M3): offset and epoch already assigned
TruncateTo(offset)                      // drop a suffix (M3: conflicting uncommitted entries)
StartEpoch(epoch)                       // record (epoch, current log end) in the epoch table
EpochAt(offset), EndOffsetFor(epoch)    // position checks
LastPosition() (epoch, logEnd)          // the log's "last entry" for elections
Read(offset, maxBytes, upTo)            // whole batches below a bound (the high watermark)
OffsetForTimestamp(ts)
Sync(), Synced()                        // make everything appended so far durable; how far that is
Retain(now, upTo)                       // retention, never above the high watermark
```

### 4.5 Retention and compaction

Retention deletes whole segments from the front, by total size (`retention.bytes`) and by
age (`retention.ms`, judged by the segment's maximum timestamp), never the active segment.
Files are closed before they are renamed or removed and nothing is memory-mapped, which is
what makes this work on Windows where Kafka itself cannot delete a segment.

Compaction (`Log.Compact`) rewrites sealed segments keeping the records a callback
accepts; it is used for the internal `__consumer_offsets` log only, whose batches the
broker writes itself, uncompressed (section 7 has the rule for what may be dropped). Each
segment is replaced by writing a side file, removing the segment's index files, and
renaming the side file over the segment, so no crash can pair an old index with a new
segment; a test stops the disk after every single operation of a pass and reopens.
Compaction of arbitrary topics would need the broker to decompress client batches; it is
a stretch goal and would bring in the first third-party dependency (for snappy, lz4 and
zstd).

Consequence of never decompressing, stated here because it is a real difference from
Kafka: for a *compressed* batch the broker validates the header and CRC but not the
records inside, and a timestamp lookup that lands inside a compressed batch resolves to
that batch's first offset instead of the exact record.

## 5. Metadata

Status: single-node form implemented (M1). Replicated in M3 without changing its users.

Cluster metadata (topics, their ids, partition counts, configs; in M3 replica assignments
and node registrations; in M2 producer-id blocks) is a state machine fed by a log of
commands. The commands are records in an ordinary log (`<data>/metadata/`), encoded with
generated codecs. A change is *proposed* (appended), and takes effect only when it is
*committed and applied*; the request that asked for it is completed by the apply step
(2.5). On restart the log is replayed to rebuild the image. In M3 this log becomes a Raft
group and "committed" becomes "committed by a quorum". Snapshots of the image, so the log
can be trimmed, are M3 work.

Topics are identified by a 16-byte id generated at creation, as in Kafka; names map to
ids. Partition directories are named by id, so deleting a topic and recreating one with
the same name cannot confuse old data with new.

## 6. Replication (M3 plan)

Status: not implemented. The storage and waiter interfaces above were shaped for it.

### 6.1 Layout

One Raft group per partition, plus one Raft group for the metadata log. The alternative,
a single Raft group for the whole broker, is simpler, but every partition would share one
leader and one log, so there is no spreading of load and one slow disk stalls everything;
it also would not look like Kafka to clients, which expect per-partition leaders. The cost
of per-partition groups is per-group overhead (timers, heartbeats); heartbeats are
coalesced into one message per node pair per interval, the standard mitigation.

The partition's Kafka log *is* the Raft log. There is no second log and no translation
between Raft indexes and Kafka offsets:

- **Entries** are record batches. A batch's `PartitionLeaderEpoch` is the Raft term of the
  leader that appended it.
- **Term and vote** persist in the partition's `hardstate` file, replaced atomically
  (write temporary, sync, rename, sync directory) before any message that depends on them
  is sent.
- **Positions.** A position in the log is the pair (offset, epoch of the last entry at or
  before it). The epoch table (4.1) gives the epoch of any offset. AppendEntries carries
  the previous position; a follower accepts if it holds that position, else it reports
  its own end so the leader can back up, and conflicting suffixes are removed with
  `TruncateTo`. Elections compare `LastPosition()` lexicographically by (epoch, offset).
- **The new leader's no-op.** Raft requires a leader to commit an entry of its own term
  before it may count earlier entries as committed. Appending a control batch would do
  it, as KRaft does on its metadata log, but it would consume an offset on every
  election, so offsets would differ from Kafka's from the first election on. Instead the
  no-op is a zero-width entry: the epoch-table record (term, log end at election). It is
  replicated and made durable like any entry, and it changes a log's last position from
  (X, old term) to (X, new term) without occupying an offset. Positions stay unique
  because every entry, data or marker, strictly increases the (epoch, offset) pair.
- **Commit and the high watermark.** The leader's commit point is the highest position
  held durably by a quorum, and it only moves once that position's epoch is the leader's
  own term (the marker or anything after it). The high watermark is the offset part of
  the commit point. Followers learn it from AppendEntries.
- **M1 is the degenerate case**: one voter, which starts a new epoch every time it opens
  a partition, writes the marker (`Log.StartEpoch`), and commits as soon as its own log is
  durable (`partition.advance` in `internal/core/partition.go`, the one function M3
  changes to count a quorum).

Leader changes reach clients the way Kafka's do: Metadata responses name the current
leader and epoch; a request to a non-leader gets `NOT_LEADER_OR_FOLLOWER`; a request
carrying a stale or too-new epoch gets `FENCED_LEADER_EPOCH` or `UNKNOWN_LEADER_EPOCH`;
all are retriable and make clients refresh metadata. `OffsetForLeaderEpoch` and the
`DivergingEpoch` field of Fetch are answered from the epoch table.

### 6.2 Risks recorded now

- The zero-width marker is this design's one departure from textbook Raft. It needs its
  own simulator invariant (replicas' epoch tables agree on the committed prefix) and a
  planted bug that skips the "own term" commit condition.
- `Log.TruncateTo(offset)` is offset-only: it keeps a zero-width epoch entry that starts
  exactly at the cut. Raft truncates to a *position* (offset, epoch), so M3 must extend it
  to drop markers newer than the position's epoch.
- Because every restart starts a new epoch, clients that track leader epochs will want to
  validate their position with OffsetForLeaderEpoch, which is not served yet. The log
  already answers the question (`EndOffsetFor`); the API arrives with the first test that
  restarts a broker under a live consumer (M2).
- Compaction makes replicas' logs differ byte for byte: each node compacts its own
  offsets log on its own timer, and Raft's position checks assume identical logs. M3 must
  either compact only through the replicated log (a compaction point agreed like any
  other entry) or exclude compacted ranges from position checks, as Kafka's replication
  does. Until then compaction is only known safe on one node.
- Hundreds of groups mean hundreds of `hardstate` files written during an election storm.
  If that is slow, the fallback is one node-wide append-only state log shared by all
  groups, synced once per batch.

## 7. Consumer groups and offsets

Status: implemented (M2) for one node. Coordinator fail-over arrives with M3.

The classic group protocol (JoinGroup, SyncGroup, Heartbeat, LeaveGroup), which every
client in the matrix uses by default. It is a state machine in the core
(`internal/core/groups.go`): a group is Empty, PreparingRebalance (collecting JoinGroup
requests), CompletingRebalance (waiting for the leader's SyncGroup) or Stable. JoinGroup
and SyncGroup responses are parked like any other waiter and released by the state
machine; session, rebalance and sync deadlines are entries in the node's one timer heap,
so a rebalance is as deterministic as a produce.

A group is coordinated by the leader of the `__consumer_offsets` partition its id hashes
to, as in Kafka, so that in M3 coordinator fail-over is just partition leader fail-over.
The topic is created through the metadata log the first time a group needs it.

**What is durable.** Two kinds of record, in that partition, in Kafka's own formats
(generated from Kafka's group-coordinator definitions, so `kafka-dump-log
--offsets-decoder` reads Heartwood's offsets log, and the harness checks that it does):

- a committed offset per (group, topic, partition);
- the group's generation, protocol, leader, members and assignments, written each time a
  rebalance completes (when the leader's SyncGroup arrives) and when the group empties.

A request that writes a record is answered when the record is committed, and a committed
offset becomes visible to OffsetFetch at that same moment, not before. On start the
partitions are replayed. A group comes back Stable with its generation and members, each
with one session timeout to make itself heard, so consumers keep heartbeating across a
broker restart with no rebalance. A rebalance that was in progress is not durable: the
members time out and rejoin.

**Compaction.** The offsets log is compacted on the retention timer: an older commit for
a key that has a newer one is dropped, and a tombstone once nothing older remains. The
rule that makes this safe, learnt the hard way (`docs/BUILD_NOTES.md`, entry 13):
compaction only judges records below the high watermark, using only knowledge that is
itself committed. M3 needs the same rule against the Raft commit index.

Alternatives considered: keeping group membership purely in memory (simpler; a broker
restart then forces every group to rebalance, which the commit-resume cell would not
notice but users would); a separate key-value store for offsets (a second storage engine
and a second replication story, for something a compacted log already does).

Not implemented: static membership's special treatment (a member with
`group.instance.id` is an ordinary member), expiry of offsets of long-empty groups,
DeleteGroups and OffsetDelete, and the newer consumer protocol (KIP-848), which no client
in the matrix uses by default.

## 8. Idempotent producer

Status: implemented (M2). Transactions are not; a transactional id or a transactional
batch is refused.

InitProducerId hands out producer ids from blocks allocated by a record in the metadata
log, so ids are unique across restarts (and, in M3, across nodes). An idempotent producer
with no transactional id always gets a fresh id with epoch 0, as in Kafka.

Each partition keeps a table: producer id -> (epoch, last sequence, the last five
batches' sequence ranges and offsets). The rules are Kafka's (`checkSequence` in
`internal/core/producers.go`): a batch whose sequence range matches one of the last five
is a retry, and is answered with the offsets it got the first time, after that first
copy is committed, and is not appended; a gap is `OUT_OF_ORDER_SEQUENCE_NUMBER`; an older
epoch is `INVALID_PRODUCER_EPOCH`; a new epoch must start at sequence 0; a producer the
partition has no record of may start anywhere, because retention may have removed its
history.

The table is a pure function of the log. It is rebuilt from the batch headers when the
partition is opened and updated by the same code on every append; nothing about it is
stored separately. So it survives a restart for the same reason the records do, and in
M3 every replica will hold the same table because every replica holds the same log, with
no extra protocol. The cost is a header scan of the whole partition at start-up; a
periodic snapshot would bound it and is M4 work if start-up time needs it. After a Raft
truncation (M3) the table must be rebuilt, since it may describe batches that are gone.

## 9. Simulator and checker (M3 plan), browser build (M5 plan)

Status: not implemented. `memfs` with crash and torn-write injection exists (M1) because
the storage-recovery test needs it.

The simulator owns N cores, N `memfs` disks and one seeded generator. Faults: crash and
restart (discarding or tearing unsynced writes), partitions, message delay, loss,
duplication and reordering, slow disk (modelled as the node being busy until a later
virtual time). Simulated clients issue produce, fetch and group requests through the same
request values the real server decodes. The checker consumes the history of acknowledged
operations and observed reads and checks the invariants listed in gate G3. Each planted
bug is a test-only flag on the core, and its detection rate is reported over the same
seeds. The browser build compiles the same simulator with `GOOS=js GOARCH=wasm` and
exposes it through `syscall/js`; nothing in the core changes.

## 10. The real server

Status: implemented (M1).

- One loop goroutine owns the core. Each connection has a reader goroutine (frame, decode,
  post event, wait for its turn) and a writer goroutine (encode, write).
- Frames larger than `socket.request.max.bytes` close the connection before allocation.
- A request for an API or version that is not served gets the protocol's
  `UNSUPPORTED_VERSION` answer where one exists (ApiVersions); otherwise the connection
  is closed, because a response cannot be encoded for a version the broker does not know.
- Configuration by flags, environment (`HEARTWOOD_*`) and an optional file. Structured
  logs. Metrics, health endpoints and the console are M5.

## 11. Failure handling summary

| Failure | Behaviour |
|---|---|
| Torn or partial write at the log tail | Truncated at recovery (4.3) |
| Crash between segment roll steps | Empty or missing newest segment is recreated; orphan index files removed |
| Disk write or sync error | The partition is marked failed and answers `KAFKA_STORAGE_ERROR`; the node does not pretend the write happened |
| Corrupt batch from a client | Rejected with `CORRUPT_MESSAGE`; nothing appended |
| Second process on the same data directory | Refuses to start (`LOCK`) |
| Client stalls reading a response | Only its own writer goroutine blocks; the loop does not |
| Node crash, leader loss, partition (M3) | Raft election; clients fail over on retriable errors |

## 12. What I would do differently with more time

- Parallelism: shard partitions across several cores, each a deterministic state machine,
  with cross-shard messages as events. Needed to scale past one CPU; not needed for the
  gates.
- Zero-copy fetch: have the core answer with (file, position, length) references and let
  the writer goroutine use `sendfile`. Committed data is immutable, so it is safe; it
  needs a reference count so retention cannot remove a segment being sent.
- Decompress on the broker, to validate inner records and compact any topic.
- Dynamic membership and partition reassignment.

## 13. Known limits of the current build (milestone 2)

Stated here so that nobody has to discover them:

- One node. No replication and no transactions yet; their API keys are not advertised.
- Consumer groups: the classic protocol only; no static-membership semantics, no expiry
  of old offsets, no DeleteGroups (section 7).
- Topics are never created on demand: a Metadata request for an unknown topic gets
  `UNKNOWN_TOPIC_OR_PARTITION`, as Kafka does with `auto.create.topics.enable=false`.
- The broker does not decompress. Inside a compressed batch it validates nothing beyond
  the header and checksum, and offset-by-timestamp and max-timestamp lookups resolve to
  the batch (its first and last offset respectively), not the exact record (4.5).
- No fetch sessions; ListOffsets up to v8; DescribeConfigs for topics only; five topic
  configs (`retention.ms`, `retention.bytes`, `segment.bytes`, `max.message.bytes`,
  `cleanup.policy=delete`), anything else is `INVALID_CONFIG`.
- Retention never removes the active segment (Kafka rolls an expired active segment and
  removes it).
- Starting a new epoch on every partition at start-up costs one small synced file write
  per partition, so start-up time grows with the partition count.
- No authentication, TLS, quotas or ACLs.
