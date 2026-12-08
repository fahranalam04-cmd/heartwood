# Heartwood design

This document covers the whole architecture across all five milestones. It was written
before the broker code and kept up to date as each milestone landed; all five are now
built, and the "Status" line under each heading records when. When the code and this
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

Status: implemented (M1); the simulator that exploits it, M3 (section 9).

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
dispatch the outputs. The simulator (section 9) is: pop the next event from a priority queue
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

There is one waiter mechanism for all of these (`pendingOp`, `produceWait` and
`commitWait` in `internal/core/partition.go`; `park` and `finish` answer exactly once,
and the node's timer heap in `node.go` holds the deadlines). In M1 the high watermark advances when the local log is durable, because a
single node is a quorum of one. In M3 it advances when Raft commits. No handler changes
between the two: that is the point of doing it this way from the start. Fetch never
returns data above the high watermark, in M1 as in M3.

Per-connection ordering: Kafka clients may pipeline requests and expect responses in
order. The host does not hand the core a connection's next request until the core has
emitted the response to the previous one (or a "no response" output for `acks=0`), with
one exception added in milestone 4: a run of consecutive Produce requests goes to the core
together (up to 8 in flight, `maxInFlight`), because a produce only needs to be appended after the
one before it, not to see it committed; that is what lets one fsync cover several
requests of one producer (`Server.pump` in `internal/server/server.go`, section 13.3).
Answers still go back in request order.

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
zero-width epochs (they left no batch behind), so the node may under-report its last
term. Section 6.7 says why that matters for voting and what a node does about it.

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
TruncateToPosition(offset, epoch)       // drop a conflicting suffix: batches and newer markers (6.2)
Holds(offset, epoch)                    // is this position a cut of this log?
StartEpoch(epoch)                       // sync, then record (epoch, current log end) in the epoch table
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

Status: implemented; replicated since M3 (section 6.5).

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

## 6. Replication

Status: implemented (M3), with the limits listed in 6.9 and section 14.

### 6.1 Layout

One Raft group per partition, plus one Raft group for the metadata log. The alternative,
a single Raft group for the whole broker, is simpler, but every partition would share one
leader and one log, so there is no spreading of load and one slow disk stalls everything;
it also would not look like Kafka to clients, which expect per-partition leaders. The cost
of per-partition groups is per-group overhead (timers, heartbeats, a small state file).

**Membership is static and every node is a voter of every group.** A cluster is the list
of nodes given to every node at start (`--cluster`), and the replication factor of every
topic is the cluster size. CreateTopics accepts a smaller requested factor and reports
the real one (a client asking for one replica gets three: more durability than asked,
never less) and refuses a larger one. This is a deliberate limit of the milestone, not of
the design: per-topic replica sets need the assignment in the topic record and a way for
non-replicas to learn leaders, and neither is needed for the gates. Changing the node
list of a running cluster is not supported.

The partition's Kafka log *is* the Raft log. There is no second log and no translation
between Raft indexes and Kafka offsets:

- **Entries** are record batches. A batch's `PartitionLeaderEpoch` is the Raft term of the
  leader that appended it.
- **Term and vote** persist in the group's `hardstate` file, replaced atomically (write
  temporary, sync, rename, sync directory) before any message that depends on them is
  sent.
- **The new leader's no-op.** Raft requires a leader to commit an entry of its own term
  before it may count earlier entries as committed. Appending a control batch would do
  it, as KRaft does on its metadata log, but it would consume an offset on every
  election, and offsets would differ from Kafka's from the first election on (the
  matrix's restart tests check exact offsets on both brokers). Instead the no-op is a
  zero-width entry, the *marker*: the epoch-table record (term, log end at election).

### 6.2 Positions: the one idea the zero-width marker needs

Think of the log as a sequence of entries of two kinds: batches, which occupy offsets, and
markers, which occupy none. Marker T sits where leader T's log ended when it was elected,
and every batch of term T comes after it. The epoch table (4.1) is exactly the list of
markers.

A *position* is a cut in that sequence, written (offset, epoch): everything before
`offset`, and of the markers that sit at `offset`, those up to `epoch`. Positions are
compared by offset, then epoch. Within one term a single leader creates the entries, so,
as in Raft, two logs that both contain position (X, T) are identical before it (log
matching).

A log *holds* (X, T) when its epoch table has T, T's range covers X (start of T <= X <=
start of the next epoch, or the log end), and X is not beyond the log end. Nothing about
bytes enters this test, which is what lets compacted logs replicate (6.6).

- **Last position** of a log: (log end, newest epoch in the table). Elections compare last
  positions by epoch first, then offset, as Raft compares (last term, last index).
- **AppendEntries** carries the previous position, then entries in order (markers and
  batches), and the leader's high watermark. A follower that does not hold the previous
  position answers with the end offset of the newest epoch it has at or below the one
  asked about (the question OffsetForLeaderEpoch answers), and the leader steps back to
  the newest position both logs hold.
- **A follower truncates only on a real conflict.** It walks the entries: one it already
  has (same epoch at that offset) is skipped; at the first it lacks, anything it holds
  beyond that point is removed with `TruncateToPosition` and the rest is appended. A
  duplicated or reordered message from the same leader therefore never shortens a log,
  which matters because the leader may already have counted the longer log.
- **`TruncateToPosition(offset, epoch)`** removes batches at or after `offset` *and*
  markers newer than `epoch` (including those sitting exactly at `offset`, which the
  milestone 1 `TruncateTo` kept). It is several disk operations (remove later segments,
  cut one file, rewrite the epoch table), and a crash between them can leave a state
  that is no cut of any log, so the intent is written first as a small marker file and
  `Open` finishes a truncation it finds announced. The milestone 1 code had no marker;
  the first test that stopped the disk after every operation of a truncation found a
  log that would not reopen (`docs/BUILD_NOTES.md`, entry 15).
- **Commit.** Each voter's *match* is the newest position of the leader's log it is known
  to hold durably. The commit point is the highest position matched by a quorum, and it
  only counts once its epoch is the leader's own term (it includes the leader's marker).
  The high watermark is its offset. Followers take min(leader's high watermark, the end
  of what this message proved they share with the leader).
- **Durability before acknowledgement.** A follower's answer is sent from `EndBatch`,
  after its log is synced (under `fsync=always`). A marker is only written after the log
  below it is synced (`StartEpoch` syncs first), so the epoch table can never describe
  offsets that a crash then takes away.

### 6.3 Elections, and what a restart knows

Standard Raft with two additions. **Pre-vote**: a node asks "would you vote for me?"
before it increments its term, and peers say no while they are hearing from a leader, so
a node cut off from the cluster does not write a new term to disk on every timeout or
depose a healthy leader when it returns. **Check-quorum**: a leader that has not heard
from a quorum for two election timeouts steps down, so clients are not left waiting on a
leader that can no longer commit.

A single-voter group skips all of it: it elects itself when it is opened. That is the
single-node broker of milestones 1 and 2, unchanged in behaviour: not a second code
path, the same one with a quorum of one.

After a restart a node knows its log and its term but not the commit point, which Raft
keeps in memory. Milestones 1 and 2 could treat the whole recovered log as committed;
with more than one voter that is wrong, and three things that leaned on it change:

- The high watermark of a group starts at the log start and is learnt from the leader.
  Retention and compaction, which never work above it, simply wait.
- The metadata image is rebuilt only up to a *commit hint*: the metadata group stores its
  high watermark in its `hardstate` whenever it advances (it advances rarely). Topics
  named below the hint are opened at start; the rest appear when the leader's commit
  point reaches the node.
- Start-up no longer deletes partition directories the image does not name: with a stale
  image those may hold replicated data the node has acknowledged. A directory is removed
  only when a topic-deleted record naming it is applied (at replay or live).

A topic's first leaders are not left to timeouts: applying the topic-created record makes
one node per partition (chosen from the topic id and partition index, so every replica
computes the same answer) start an election immediately.

### 6.4 What clients see

Metadata lists every node of the cluster and, for each partition, the leader this node
believes in and its epoch (the Raft term). Produce, Fetch, ListOffsets and
OffsetForLeaderEpoch are served by the leader only; any other node answers
`NOT_LEADER_OR_FOLLOWER`, and a leader that loses its term completes what was waiting on
it with the same code. A request carrying a stale or too-new epoch gets
`FENCED_LEADER_EPOCH` or `UNKNOWN_LEADER_EPOCH`. All are retriable and make clients
refresh metadata. CreateTopics and DeleteTopics go to the metadata leader (the
"controller" in Metadata responses); another node answers `NOT_CONTROLLER`.

- `acks=all` is answered when the batch is below the high watermark: held durably by a
  quorum. `acks=1` when it is durable on the leader; such a record can be lost if the
  leader fails before replicating it, as in Kafka.
- A produce that was waiting when its leader stepped down gets an error although the
  batch may still be committed by the next leader. Without idempotence the client's
  retry can then duplicate it, as in Kafka; with idempotence the retry is recognised.
- A deposed leader that has not noticed yet can still serve Fetch below its own high
  watermark. That data is committed, so the answer is stale but never wrong.

### 6.5 Metadata, producer ids and the coordinator in a cluster

- **Metadata** is the state machine of the metadata group. `applyRecord` is a function of
  the record alone (no clock, no randomness), so every replica computes the same image.
  The cluster id is a record too: the first metadata leader proposes one if the image
  has none. (Two on-disk formats changed for this without a version bump, because no
  release exists: the cluster id left the `node` file, and the producer-id block record
  gained the incarnation it belongs to. A data directory written by a milestone 2
  build is not readable by this one, and nothing tries to convert it.)
- **Proposals from other nodes.** Two things are proposed by whichever node a client
  happens to ask: a block of producer ids, and the creation of `__consumer_offsets`.
  A node that is not the metadata leader forwards the *intent* to the leader, which
  builds the record; the requester acts when it sees the record applied, and repeats the
  intent if it does not.
- **Producer state** (section 8) is a function of the log, rebuilt when a node becomes
  leader of the partition, which also covers truncation: only followers truncate, and
  followers keep no producer table.
- **The group coordinator** of a group is the leader of the offsets partition its id
  hashes to. On gaining leadership a node replays that partition (its whole log: a
  leader's log is never truncated, so all of it will be committed once the marker is)
  and serves the groups once its marker is committed. On losing it, it forgets them and
  answers `NOT_COORDINATOR`. Members find the new coordinator and carry on with the
  generation the log recorded.
- **OffsetFetch is a linearizable read.** A deposed coordinator could otherwise return a
  committed offset older than one a newer coordinator has acknowledged. Before
  answering, the coordinator confirms it is still leader with one round of heartbeats to
  a quorum (Raft's ReadIndex); no clock assumption is involved.
- **Two verdicts wait for the same confirmation**, because a client acts on them
  destructively and they are only true of the *current* log: "that fetch offset is
  beyond the end of the log" (`OFFSET_OUT_OF_RANGE`, on which a consumer resets its
  position) and "your sequence numbers do not follow" (`OUT_OF_ORDER_SEQUENCE_NUMBER`,
  fatal to an idempotent producer). A leader deposed without noticing has a shorter log
  than its successor and would say both to healthy clients. Unconfirmed, the answer is
  `NOT_LEADER_OR_FOLLOWER`. Both were found by the simulator once it had clocks that
  stall (BUILD_NOTES 21). The common path, a fetch within the log or a batch in
  sequence, pays nothing.

### 6.6 Compaction and Raft (risk 1 of milestone 2, resolved)

Each node compacts its own copy of an offsets partition, so replicas' files differ.
That is sound because nothing in 6.2 compares bytes, provided:

1. Compaction only removes records below the node's own high watermark, judged only by
   records that are themselves below it (BUILD_NOTES 13). Truncation never reaches below
   the commit point, so the two never touch the same offsets.
2. A compacted batch keeps its offset range and epoch (`record.Filter`), and compaction
   never changes the log end or the epoch table.
3. The rule for what is superseded is computed from the log itself (first pass: newest
   offset per key below the high watermark; second pass: rewrite), not from the
   coordinator's memory, so a follower can compact too.
4. A follower catching up through a compacted stretch receives batches with offset gaps
   between them. `AppendAt` accepts a batch that starts beyond the log end on a
   compacted log, and if a marker or the end of the leader's log lies inside a gap the
   follower moves its log end there by starting a new segment at that offset
   (`AdvanceTo`), which makes the new end durable in the segment's name.
5. Why a follower with gaps cannot become a leader that lacks something: a record is only
   compacted away when a committed record supersedes it, and a node that lacks the
   superseding record has a last position behind a quorum's, so it loses the election.

Until the campaign of 6.8 is green with compaction enabled, compaction runs only in
single-voter groups; the checklist says which state the code is in.

### 6.7 The marker and voting (correcting milestone 1's note)

Section 4.3 used to say that a node which loses a zero-width epoch "can lose an election
but cannot claim entries it lacks". That missed the voter's side: a node that
under-reports its last epoch can *grant* a vote it should refuse, and with it elect a
leader that lacks committed entries. So every path that can drop a marker matters:

| Path | When | Inside the fault model? |
|---|---|---|
| `TruncateToPosition` | a follower removing a conflicting suffix | by design; never below the commit point |
| `trimEpochs` at recovery | a marker pointing past the recovered log end | prevented: the log is synced before a marker is written |
| `Retain` | markers below the log start collapse into the one in force there | harmless: the newest marker always survives, and positions below the log start are committed |
| `rebuildEpochs` | the `epochs` file is missing or fails its checksum | outside it (damage to a synced file); a node that had to rebuild neither votes nor stands until it has accepted entries from a leader |

The simulator checks the property directly: after any crash under `fsync=always`, a
node's last position is not behind any position it acknowledged.

### 6.8 Simulator, checker and planted bugs

See section 9.

### 6.9 Status checklist (updated as the milestone proceeds)

- [x] storage: `TruncateToPosition`, `Holds`, `StartEpoch` syncs first, crash-safe
      truncation (a redo marker; BUILD_NOTES 15), hard-state file
- [x] core: Raft per group (pre-vote, election, replication, commit, check-quorum)
- [x] core: multi-voter start-up (commit hint, no directory sweep, cluster-id record)
- [x] core: leader-only serving, NOT_CONTROLLER, forwarding of intents
- [x] core: coordinator load and unload on leadership change; OffsetFetch read barrier
- [x] simulator: network, faults, clients, checker; cluster determinism test
- [x] planted bugs (seven) and campaign tests; 3,000 runs clean before the full campaign
- [x] the full campaign of 10,000 seeds per profile, and planted-bug rates, in `reports/sim.json`
- [ ] compaction in multi-voter groups (6.6 items 3 and 4): not enabled; the offsets
      log of a cluster grows until it is
- [x] server: peer transport, `--cluster`; three servers on loopback (`TestThreeNodeCluster`)
- [x] real-process chaos test; the six failover cells, proven against a three-broker
      Kafka first (on the laptop the Kafka cluster runs only briefly, alone, under the
      benchmark lock, with 2.5 GB free and 128 to 256 MB heaps: `scripts/cluster.sh`)
- [ ] not planned for this milestone: replication factor below cluster size, changing
      membership, a follower that has fallen behind the leader's log start (it needs the
      equivalent of a snapshot install; until then it stays behind and says so in its log)

What the simulator showed about its own planted bugs. Two results are facts about the
design: `TestPlantCommitOldTerm` is never detected, because a leader's marker always
travels in the same message as the older entries it protects, so the condition the flag
removes is never the deciding one; and `TestPlantNoTermCheck` is detected rarely,
because check-quorum makes a stale leader step down within two election timeouts, which
leaves a narrow window for its messages to do harm. The third was a gap in the
simulator, since closed: `TestPlantNoReadBarrier` was detected nowhere until the
simulator gained clocks that stall and clients that read committed offsets from every
node (BUILD_NOTES 20). With trustworthy clocks check-quorum deposes a stale coordinator
before its successor has acknowledged anything, so the barrier has nothing to stop; it
earns its place exactly when a clock cannot be trusted.

## 7. Consumer groups and offsets

Status: implemented (M2); coordinator fail-over since M3 (section 6.5).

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
periodic snapshot would bound it and is M4 work if start-up time needs it. In a cluster
only the leader keeps the table, and builds it when it becomes leader (6.5); that is also
the answer to truncation, since a node that truncates is a follower and holds no table.

## 9. Simulator and checker (milestone 3), browser build (milestone 5)

Status: implemented (M3); driven by hand and built for the browser in M5 (9.1). Results
are in `reports/sim.json`, `reports/wasm.json` and the README.

`internal/sim` owns N cores, N `memfs` disks, a virtual clock and one seeded generator.
It is itself held to the determinism rules of 2.2 (`detlint` covers it): no goroutines, no
clock, no map-order dependence. One run is a pure function of (profile, seed).

**The loop.** A priority queue of events ordered by (virtual time, sequence number). An
event is delivered to its node with `Handle`; the seed decides whether `EndBatch` follows
at once or after more events due at the same instant; the node's outputs become future
events. Each node's next timer deadline is an event too.

**Faults**, all drawn from the seed:

- network: per-message delay (so reordering), loss, duplication; partitions that cut a
  set of links for a while, one-way or both ways; client connections are subject to the
  same;
- process: crash (the node object is discarded; the disk keeps only what was synced, with
  the unsynced tail of each file lost or torn at a random byte) and restart;
- disk: a slow disk, modelled as the node handling nothing for a stretch of virtual time;
- clock: a stalled clock. For a while one node's clock stands still (as a suspended
  virtual machine's does) while the node goes on handling whatever reaches it, and its
  timers stay late by that much afterwards. Raft's safety never reads a clock; two of
  the broker's conveniences do (check-quorum, and refusing to vote while a leader is
  heard), and this fault is what stops them from hiding a stale leader from the checker.

**Clients** are part of the simulation and speak in the same request values the real
server decodes: an admin that creates topics; producers, idempotent or not, with
`acks=all` or `acks=1`, that refresh metadata and retry on retriable errors and on
silence; fetchers that read partitions from the leader; committers that commit and read
back group offsets through the coordinator, giving up on a silent coordinator quickly;
and hunters, which read a committer's offset from every node in turn, coordinator or
not, because a node that was the coordinator a moment ago is the one that could answer
with something stale. A response that never arrives is a timeout
to the client, and the operation's outcome is then *unknown*.

**The checker** works from the history the clients saw plus direct inspection of the
nodes, and checks, with these exact meanings:

1. *No acknowledged record is lost.* Every record of a produce that was answered with
   success under `acks=all` is in the final log of its partition at the offset the
   answer gave. A produce whose outcome is unknown or an error may be there or not.
   `acks=1` successes are counted but not required to survive a leader failure.
2. *Offsets are gap-free and ordered as acknowledged.* The final log of a data partition
   has every offset from its start to its high watermark exactly once, and if one
   produce was acknowledged before another was sent, its records have lower offsets.
3. *No duplicates from an idempotent producer.* Each (producer id, epoch, sequence)
   appears at most once in the final log. Non-idempotent retries may duplicate.
4. *Committed offsets never regress.* Each key (group, topic, partition) is written by
   one committer with increasing values. An OffsetFetch must return at least the largest
   value whose commit was acknowledged before the fetch was sent, and no value that was
   never sent.
5. *At most one leader per group per term*, observed on the nodes at every step.
6. *Replicas' committed prefixes agree.* At checkpoints and at the end, for every pair of
   nodes and every group: below the smaller of their high watermarks, the epoch tables
   agree and every offset both hold has identical bytes (in a compacted log one side may
   lack an offset the other still has).
7. *A crash forgets nothing acknowledged.* After a restart a node's last position in each
   group is not behind any position it acknowledged to a leader, and its term and vote
   are not behind what it sent (6.7).

A run ends by healing every fault, restarting every node, and waiting for the cluster to
answer; then the final logs are read through the client API as well as from the disks.
A run that does not converge after healing is counted and reported as such; it is not
silently dropped from the denominator.

**Planted bugs** are test-only flags on the core, each run over the same seeds as the
clean build, and a detection means a *checker invariant* fired (the report says which); a
hang or a crash of the simulator does not count:

| Flag | The bug |
|---|---|
| `TestPlantAckBeforeQuorum` | `acks=all` is answered when the batch is durable on the leader alone |
| `TestPlantAckBeforeSync` | a follower acknowledges entries before syncing them |
| `TestPlantNoTermCheck` | a node accepts AppendEntries from a leader of an older term |
| `TestPlantNoDedup` | a retried idempotent batch is appended again (milestone 2) |
| `TestPlantCommitOldTerm` | a leader counts a quorum's match as committed before its own marker is part of it |
| `TestPlantVoteAnyLog` | a vote is granted without comparing last positions |
| `TestPlantNoReadBarrier` | OffsetFetch is answered without confirming the coordinator still leads (6.5) |

The table lives in `internal/sim/plants.go`, outside the tests, so the browser build can
offer the same bugs.

**Profiles** (the campaign reports seeds, operations, faults and violations per
profile): a three-node cluster under crashes and torn writes; a three-node cluster under
partitions, loss, duplication and reordering; a five-node cluster under everything at
once, slow disks and stalled clocks included; and a three-node cluster with frequent
partitions and long clock stalls. Their exact parameters live in `internal/sim` and are
printed into the report.

**Determinism.** The same (profile, seed) is run twice and must produce the same hash
over every event delivered and every output produced, and the same bytes on every disk.
The planted map-order bug of milestone 1 is the negative control here as well.

Ten runs (five profiles, two seeds each) have their hashes pinned in
`internal/sim/golden_test.go`, recorded before milestone 5 touched the simulator: any
later change that alters what a run does, however slightly, fails that test.

### 9.1 Driving a run by hand, and the browser build (milestone 5)

**Seeing a run.** After `World.Trace()` the simulator records each delivered event with a
description (an AppendEntries of which group, term and position; a client's request; a
fault), each client request with its outcome (acknowledged at an offset, refused with an
error, or no answer and so unknown), and each invariant found broken. A violation found
when the final logs are judged points at its evidence: an acknowledged record missing
from the final log points at the event in which the acknowledgement arrived. `Snapshot`
and `LogOf` read every node's groups (role, leader, term, log start and end, synced
offset, high watermark), the cut links and the messages in flight. None of this draws
from the generator, schedules an event or writes to the hash, so a traced run is the same
run; the golden runs above are replayed with tracing on (`web/test/scenarios.json`) and
match.

**Driving a run.** `Step`, `RunFor`, `Crash` (power loss, torn write, or every unsynced
write lost), `Restart`, `Partition`, `Heal`, `SlowDisk`, `StallClock`, `SetNetwork`
and `Finish`, which is the end of `RunToEnd` (heal, converge, read back, judge) split out
so a person can call it. Each is an input to the run. The determinism contract is:
*a session is a pure function of its seed, profile, planted bug and input log*, where the
log holds the calls that change the run, in order, and every call is applied between two
events. `RunFor(d)` delivers every event due up to `now + d` and then sets the clock
there; since no event is scheduled except while one is handled or by an input, where the
clock stopped between two inputs cannot matter, which is why one script cut into slices
of 7, 50 or 500 ms gives one hash (`internal/simapi` tests this, and the browser check
repeats it). Calls that only read change nothing; a test makes every read call between
every input and compares hashes.

**`internal/simapi`** wraps a world in a `Session` that answers calls named by a string
with JSON arguments and a JSON result, records the input log, and can replay one.
`cmd/simwasm` is that dispatch compiled for `GOOS=js GOARCH=wasm` behind one JavaScript
object (`create`, `call`, `close`, `profiles`, `plants`, `exit`); seeds and hashes cross
as strings because a JavaScript number cannot hold 64 bits. Nothing in the core or the
simulator knows it is in a browser. `web/API.md` lists every call and its cost;
`web/index.html` is the demo page (the simulator in a Web Worker, with the seed, profile, planted bug and input log in the URL); `web/lab.html` is the plain test page.

**Proving the two builds agree.** `cmd/simreplay` plays the scenarios natively and writes
every input with the result it got; Node loads the WebAssembly build (driven by our own
script, because Go's `wasm_exec_node.js` treats a program waiting for calls as
deadlocked) and must get the same result for every call and the same verdict.
`scripts/wasm.sh` does both; it is part of `scripts/test.sh` and has a CI job, and it fails
rather than skips when Node is missing. The build is about 6.9 MB (1.8 MB gzipped), most
of it the generated codec and `fmt`.

## 10. The real server

Status: implemented (M1); admin listener, console and containers in M5 (10.1, 10.2).

- One loop goroutine owns the core. Each connection has a reader goroutine (frame,
  decode, post event) and a writer goroutine (encode, write).
- **Per-connection ordering.** Kafka promises that the requests of one connection are
  processed in order and answered in order, and clients may rely on a request seeing the
  effects of the one before it. The loop therefore hands a request to the core only when
  every earlier request of its connection has been answered, with one exception: a run
  of Produce requests. A produce need not see the previous one committed, only be
  appended after it, so consecutive produces go to the core together (at most 8 are
  read ahead), and one sync covers them all (section 13). Answers are put back into request
  order by the loop before they reach the writer.
- In a cluster, each node dials every other node and sends on that link only; what it
  receives arrives on the links the others dialled. A link has a bounded queue and is
  best effort: a full queue or a dead connection drops messages and Raft retries. Peer
  messages are generated codecs like everything else on the wire.
- **A link must notice a dead peer without writing to it** (`internal/server/peers.go`).
  The only traffic back on a link is a one-byte ping from the receiver every quarter of
  an election timeout (`pingPeer`); the sender reads it (`watchLink`), so a FIN or reset
  ends the link at once and, once the peer has pinged, one election timeout of silence
  does, and the sender redials (re-resolving the name) with nothing queued. Without this
  a node that had nothing to send to a peer (a follower sends nothing to other
  followers) kept a link to a replaced pod's vanished IP as if it were up, and its votes
  went into a send buffer for up to a minute: the Kubernetes stall of 10.2. Alternatives
  considered: TCP keepalive does nothing while unacknowledged data is queued, and
  `TCP_USER_TIMEOUT` is Linux-only and still needs a write to start its clock; neither
  sees the FIN on an idle link. A new peer protocol version was rejected because nodes
  of the old and new versions must keep talking during a rolling upgrade: the magic is
  unchanged, an old receiver never pings and the sender only applies the idle limit to
  a peer that has pinged, and an old sender never reads the pings (they sit in its
  receive buffer; if it ever fills, the receiver closes the connection and the old sender
  redials on its next write).
- Frames larger than `socket.request.max.bytes` close the connection before allocation.
- A request for an API or version that is not served gets the protocol's
  `UNSUPPORTED_VERSION` answer where one exists (ApiVersions); otherwise the connection
  is closed, because a response cannot be encoded for a version the broker does not know.
- Configuration by flags, environment (`HEARTWOOD_*`) and an optional file. Structured
  logs through `log/slog`, as text or JSON (`--log-format`), at a chosen level
  (`--log-level`), every line carrying the node id.

### 10.1 Admin listener and console (milestone 5)

`--admin host:port` starts a plain HTTP listener (`internal/server/admin.go`). It has no
authentication, like the peer port, and must not be reachable from outside.

- **Reading the core without breaking its rules.** HTTP handlers run on their own
  goroutines, and the core belongs to the loop goroutine. A handler posts a closure to the
  loop's event channel (`inspectReq`), the loop runs it between two events and hands the
  copy back. The core gains read-only accessors (`ConsumerGroups`, `Voters`, `Groups`,
  `Stats`) and no locks.
- **`/metrics`**: Prometheus text format, written by hand (the broker has no
  dependencies): requests and a latency histogram per API key, measured from the moment
  the request's last byte was read to the moment its answer was handed to the
  connection's writer; client and peer bytes in and out; connections; the core's
  counters (batches appended and replicated, syncs, truncations, parked fetches, retention);
  per Raft group and node: log size, segments, start, end, synced offset, high watermark,
  term, leader, leadership and readiness; per consumer group: members, generation,
  committed offsets and lag. A test parses the whole output with a strict format checker.
- **`/healthz`** answers 200 while the loop answers: the process is alive and not wedged.
  **`/readyz`** answers 200 when every Raft group on the node has a known leader, none has
  failed, and any group this node leads has committed its first entry. A restarted node
  is therefore not ready until it has heard from the leaders, which is what a rolling
  restart must wait for before taking down the next node.
- **The console** (`internal/server/console/`, embedded with `go:embed`, plain HTML and
  JavaScript, no build step): brokers, topics, every partition's leader, replicas, log
  start and high watermark, consumer groups with members and lag, the node's own Raft
  groups, a live tail of a partition and a produce form. It gets its data through the
  Kafka protocol from the node itself (`internal/kclient`), so it sees exactly what a
  client would; only the Raft details come from the core. The produce form writes with
  `acks=all` to the partition's leader.

### 10.2 Containers and Kubernetes (milestone 5)

- **Image** (`Dockerfile`): a static build copied onto `distroless/static-debian13:nonroot`,
  running as user 65532, with no shell. Health checks therefore use the binary itself:
  `heartwood probe URL` exits 0 on a 200. A second target holds `hw-smoke`, the franz-go
  test client of the CI jobs (`matrix/smoke`).
- **Identity.** `--node-id auto` takes the number after the last `-` of the host name plus
  one, so pod `heartwood-0` of a StatefulSet is node 1. In a cluster an empty
  `--advertise` means "my entry in `--cluster`", so every node can listen on `0.0.0.0` and
  advertise its stable DNS name (`heartwood-0.heartwood`).
- **StatefulSet** (`deploy/k8s/heartwood.yaml`): three pods with a volume each, a headless
  service that publishes not-ready addresses (peers must reach each other before any of
  them can be ready, since readiness needs a quorum), `Parallel` pod management (one pod
  alone can never become ready, so ordered start-up would wait forever), a startup probe
  so a long recovery is not killed by the liveness probe, readiness on `/readyz`, and a
  PodDisruptionBudget of one. A rolling update still replaces one pod at a time and waits
  for it to be ready.
- **Compose** (`deploy/compose.yaml`): the same three nodes on one Docker network, each
  console published on the host.
- **Evidence.** None of these files has been run on the development laptop, which has no
  Docker; CI runs them on every push. In run 48057278539 (`7f23655`): the image is
  13.0 MB and runs as user 65532 (`reports/image-ci.json`, `image_bytes`, `image_user`);
  compose's three nodes served the smoke client 1,000 records, each consumed once
  (`reports/compose-ci.json`, `smoke.facts`); and the `kubernetes` job replaced the three
  pods of the StatefulSet on a single-node kind cluster inside the CI runner, each after
  the previous one passed `/readyz`, under an `acks=all` producer and a group consumer
  running in a pod: 5,315 records acknowledged, 0 lost, 0 duplicates, the longest gap
  between acknowledgements 5,531 ms against the 20 s bound
  (`reports/kubernetes-rolling-ci.json`, `rolling.facts`). That is a restart with the
  same image on one machine, not an upgrade on a real cluster.
- **The rolling restart stalled once; the cause is fixed, and the test is now bounded.**
  In the `kubernetes` job's first run (`reports/kubernetes-rolling-ci-47996516515.json`)
  no record was acknowledged for 73,211 ms (`longest_gap_between_acks_ms`) and every pod
  was unready for about 70 s, starting as the third pod was replaced. The cause was the
  peer link described in 10: a broker that had nothing to send to a replaced pod kept a
  link to its vanished IP, and when the next pod went the two survivors could not complete
  a vote over it until its send buffer filled. Repeated CI runs with diagnostics saw such
  links in 14 of 15 repetitions of the unfixed build, for 8 to 67 s, and in 0 of
  16 of the fixed one (`reports/kubernetes-stall-*.json`); the
  73 s stall itself was not reproduced there, and the laptop test
  `TestRollingRestartWhenReplacedPeersVanish` reproduces it. The whole account is
  BUILD_NOTES 26.
- **The gap bound.** `hw-smoke rolling -max-gap` fails a run in which acknowledgements
  stop for longer than the bound, counted up to the end of producing; the Job sets 20 s.
  One pod replacement takes away at most one leader while the readiness gate keeps two
  nodes serving, and the client gets past that loss within about 11 s: up to 2 s before a
  follower stands (the election timeout is drawn between 1 and 2 base timeouts of 1 s),
  up to 2 s more for one split vote, up to 1 s for a link to a replaced peer to be noticed
  (the peer idle limit), and on the client's side up to 5 s before franz-go refreshes its
  metadata (`MetadataMinAge`) plus about 1 s of retry backoff; a client dial into the dead
  address (franz-go gives up after 10 s) fits inside it. With the peer links fixed the
  rollout's steps take about 4 s (31 of 32 after the fix 3.6 to 4.7 s), so if the next
  pod leads the partitions too a second loss can fall into the same gap and add the time
  between the two: 15.7 s, plus a quarter for a 2-CPU runner. That chain is derived, not
  observed. A pod's restart
  time is deliberately left out; a gap that contains one means the gate failed, which is
  what the bound must catch. Not covered: a step of about 5 to 11 s that still chains
  (up to about 22 s in theory), and a third loss in the same gap (every partition moving
  twice onto the next pod to go, about 20.4 s); neither seen in 16 repetitions. Clean
  gaps on record run from 37 ms to 10.2 s; the longest, in a fixed-build run, was one
  leader loss and, by its timing, a client dial into the dead address (BUILD_NOTES 26).
- **The readiness rule** makes the rollout wait for a known leader, not for a replica that
  has caught up, nor for every peer to have reached the restarted node. Neither caused
  the stall; the second is now a window of about one second rather than a minute.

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

## 13. Performance (milestone 4)

Status: measured (M4). The numbers are in `reports/bench.json` and the README; this
section is about what they mean for the design.

### 13.1 How the head-to-head is run

`hw-matrix -bench` (`scripts/bench.sh`): Apache Kafka 4.4.0 and Heartwood, one node each,
on the same machine, driven by Kafka's own `kafka-producer-perf-test`,
`kafka-consumer-perf-test` and `kafka-e2e-latency` with identical arguments. One broker
runs at a time, each run on a fresh data directory; the contenders are interleaved run
by run and the order rotates, so drift in the machine's load hits them equally; total
CPU load is sampled for 30 seconds before every session and recorded, and the harness
waits for a quiet machine by a rule fixed in the code (measure at or below 15%; after
ten minutes accept up to 30%; give up after forty). The machine was shared and mostly
not quiet, so most sessions of the committed run started above 15%; the README prints
every session next to its load instead of leaving that to the medians. Nothing is
deleted during a run.
Durability is like for like: Kafka's default (no fsync per batch) against `--fsync
never`, which is page-cache durability on both sides (neither has forced a record to
disk when it acknowledges it). Heartwood's own default, `--fsync always`, is measured and reported separately.

Three targets were fixed before any of this was built and are not moved: at least half
of Kafka's single-node producer throughput at `acks=1`; start-up under a tenth of
Kafka's; idle memory under a fifth.

### 13.2 Where the time goes

A CPU profile of the broker under `kafka-producer-perf-test` with `--fsync never` was
taken once during this work. It was not kept as a report, so only its shape is used
here: most of the broker's time was inside system calls (the file write per record
batch, and socket reads and writes); request decoding, checksum validation and the
core's bookkeeping together were a small part.

What the reports do hold is the broker's CPU time per million records produced: about a
third of Kafka's in the head-to-head. Multiplied by the records per second of the same
row it comes to roughly one core's worth of CPU while the producer runs, spread over
the core's thread, the goroutines that read and write sockets, and the runtime. So it
was not established whether the single-threaded core or the Java load tool limits this
workload. An earlier version of this section said the broker used 40% of one core and
that the client was therefore the limit; the CPU-time figures in the reports do not
support that, and it is withdrawn. The three targets were met by the first measurement,
before any optimisation.

What the first measurement did show was a weakness in Heartwood's own default. With
`--fsync always` it produced at a fifth of its `--fsync never` rate, and the reason was
not the disk but the server: a connection's next request was not read until the
previous one had been answered, so each request of a producer waited for its own fsync
and group commit (2.4) never had more than one request to group.

### 13.3 What was changed, and what was tried and dropped

| Change | Kept? | Effect (median of 5 interleaved runs, before -> after) |
|---|---|---|
| **Produce pipelining.** Consecutive Produce requests of a connection are handed to the core together (up to 8 read ahead), so one sync covers several; every other request still waits for its predecessors to be answered, which is Kafka's per-connection ordering promise (section 10). | yes | see the README's optimisation table, generated from `reports/optimisation-pipelining.json` |
| **One write per batch of events.** `Log.Append` collects record batches in memory and writes them to the segment with a single call at the end of the batch of events. Motivated by the profile (the write call per record batch was among its largest items). | no: kept on a side branch (`experiment/coalesced-writes`, commit 4060987), not merged | see the README's optimisation table, generated from `reports/optimisation-coalesced-writes.json` (the "after" binary was built from that branch commit, the "before" binary from main): the medians rose by a few per cent with overlapping ranges, and broker CPU per record stayed inside its own spread, on a machine that was not quiet. Whether that is noise or a small real gain (fewer write calls on a core thread that may be near its limit, 13.2) this benchmark cannot say. A gain that cannot be told from noise is not worth what merging it would cost: every piece of evidence in this repository (matrix, chaos test, simulator campaign, head-to-head) was gathered on a build without it, and a change to how the log is written would need all of it again. |

Not attempted, with reasons: zero-copy fetch (`sendfile`), because the consumer test
shows no gap to close (in the quiet runs both brokers were read at the same rate, which
points at the tool) and it needs reference counting against retention (section 12);
replication pipelining and the three-node comparison, which is the stretch goal: three
Kafka JVMs beside the load tools on a 16 GB laptop that other work was sharing.

### 13.4 What the comparison does not show

The comparison is one partition, one producer, one consumer, on a Windows laptop, with
Kafka confined to a 512 MiB heap, which handicaps it against its recommended settings. Each session measures `acks=1` first, on a freshly
started broker, so Kafka's `acks=1` figure includes some of the JVM warming up (its
`acks=all` figure, taken second, is a few per cent higher). Kafka is built to scale across cores, partitions and
disks; Heartwood's core is one thread by design (2.3), and this workload never asks for
more. A fair summary is that a single-threaded, single-file-per-partition broker in Go
is in the same league as Kafka at small scale and far lighter to start and to keep
running; it is not evidence about large clusters.

## 14. Known limits of the current build (milestone 5)

Stated here so that nobody has to discover them:

- The container image, the compose file and the Kubernetes manifests have run only in
  GitHub Actions (the development laptop has no Docker), Kubernetes only as a
  single-node kind cluster. As of run 48057278539 (2026-12-08) their jobs had passed in
  every run since they were added, eight runs (README footnote 25 lists them; 10.2).
- A rolling restart on Kubernetes stalled acknowledgements for 73 s in the job's first
  run; nothing was lost. The cause, peer links that kept a replaced pod's vanished
  IP, is fixed, the test now fails past a 20 s gap, but that stall itself was never
  reproduced on Kubernetes (10.2, BUILD_NOTES 26). No zero-downtime claim is made: a
  leader's pod going away still costs an election and a client metadata refresh.
- The `matrix` job's three-broker step lost a node at start-up in three runs; the
  cause was never captured, and the port move made since is an untested guess. As of
  run 48057278539 (2026-12-08) the step had passed in every run since (48003645539,
  48006616289, 48009512786, 48014953942, 48053726547, 48057278539; in 48049307889 it did
  not run), the first of them still on the old ports, so that is no proof (BUILD_NOTES 25).
- The admin listener and the console have no authentication; the console's produce form
  writes to any topic. Bind `--admin` to a private address.
- The StatefulSet's cluster list names three pods: changing `replicas` is not supported.
- The browser build of the simulator is about 6.9 MB (1.8 MB gzipped), and its calls are
  synchronous: a long `run` holds the page's thread.

- No transactions; their API keys are not advertised.
- Cluster membership is static and every node replicates every partition (6.1): no
  per-topic replica sets, no reassignment, no adding or removing nodes.
- A follower that has fallen behind the leader's log start cannot be caught up (it needs
  a snapshot install); it stays behind and the leader logs it.
- The offsets log is compacted only in single-voter groups (6.6); in a cluster it grows.
- The metadata log is never trimmed (no snapshots of the image).
- Metadata responses list every node as in-sync: Heartwood commits by quorum and keeps
  no ISR.
- A deposed leader that has not noticed yet can serve Fetch and ListOffsets from its own,
  possibly stale, high watermark. What it returns is committed data, never wrong data.
  Where staleness would mislead a client (OffsetFetch, an offset reported out of range,
  a sequence reported out of order) the answer waits for a quorum to confirm the
  leadership (6.5).
- Nodes talk to each other in plain TCP with no authentication: the peer port must not
  be reachable by anything but the cluster.
- The chaos test on the development machine kills processes. The variant with network
  partitions between real processes (`scripts/chaos-partitions.sh`, iptables on Linux)
  can only run in CI, on request. Every run of it is committed
  (`reports/chaos-partitions-ci*.json`, the latest without a run number), and the README's
  footnote 19 lists them, derived from those files: as of run 48057278539, five runs, all
  passed.
  Everything else known about partitions comes from the simulator.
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
- No authentication, TLS, quotas or ACLs.
