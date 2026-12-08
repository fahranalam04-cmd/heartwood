# Interview notes

Questions an interviewer is likely to ask about Heartwood, answered from the code. Each
answer has three layers: **what** it does, **why** it is built that way and what the
alternative would cost, and **where it broke or stops being true**. The third layer is
where the stories from `docs/BUILD_NOTES.md` (cited as "entry N") come in. Where this
file, a comment and the code disagree, the code is right; file and function names are
given so that every claim can be checked.

Where the numbers come from. Results (what the project measured: matrix cells, simulator
seeds, crash trials, benchmark figures, CI runs) are the README's, each traceable there to a
key in `reports/*.json`. The numbers inside the stories of what broke (how many trials
failed before a fix, how long a test took, what a probe saw, a timestamp from a CI log,
the arithmetic of a bound) come from the build log, `docs/BUILD_NOTES.md`, cited as
"entry N" beside them; they were recorded when they happened and are not in a report.

## Architecture and determinism

### 1. What is the core, and why is it single-threaded?

**What.** Everything that decides behaviour lives in `internal/core` and the packages it
uses (`internal/storage`, `internal/record`, `kmsg`). A node is a state machine with
three calls: `Node.Handle(now, ev)` takes one event (a decoded request, a closed
connection, a peer message, a tick), `Node.EndBatch(now)` is the group-commit point, and
`Node.TakeOutputs()` hands back responses and peer messages (`internal/core/node.go`).
The core never reads a clock, starts a goroutine or touches a socket; time arrives on
every event and the disk is the injected `storage.FS`.

**Why.** So that a run is a function of its inputs. The same core runs under the real
server (`internal/server`, `Server.loop`), the cluster simulator (`internal/sim`) and the
browser build (`cmd/simwasm`), and a failure the simulator finds replays from its seed.
The conventional design, a goroutine per connection with locks, uses every core but lets
the Go scheduler choose the interleaving, so a failure seen once cannot be replayed
(`docs/DESIGN.md` 2.3).

**Where it costs.** The core uses one CPU. Pure work (frame reading, decoding, encoding)
runs on connection goroutines, which cannot break determinism wherever it runs. The
benchmark is one partition and does not test scaling across cores, which Kafka's design
does and this one does not.

### 2. How do you know the core really is deterministic?

**What.** Two halves. Statically, `internal/detlint` (`detlint.Check`) parses the core
packages and fails on any import of `time`, `net`, `os`, `sync`, `math/rand`,
`crypto/rand`, `runtime` and others, on any `go` statement, `select` or channel, and on
any `range` over a map without a `detlint:ordered` comment saying why order cannot leak.
Dynamically, `TestSameSeedSameExecution` (`internal/core/determinism_test.go`) runs a
seeded workload with restarts and torn-write crashes twice and compares a hash over every
output and every byte on disk; the cluster simulator does the same for whole clusters
(`TestClusterDeterminism`, `internal/sim/plants_test.go`).

**Why both.** Go randomises map iteration per run, so hidden map-order dependence shows
up as a hash mismatch, but only if the workload reaches it; the static check rules out
the constructs that would let the dynamic test pass by luck. Each has a negative control:
the test-only `core.Config` flag `TestPlantMapOrder` makes a handler range over a map,
and the test must notice
(`TestDeterminismCheckCatchesMapOrder`). In the committed reports it was noticed in 20 of
20 seeds single-node and 400 of 400 pairs in the cluster simulator, but that is the luck
of one run: the planted dependence rests on Go's random map order, so a given seed may
happen to iterate in the harmless order, and the tests only require at least one
detection.

**Where it broke.** The first version of the determinism test passed while doing almost
nothing (entry 6): its script marked a connection busy until a response arrived at the
end of a batch, so responses emitted inside a batch left the connection busy forever and
most steps were skipped. It was noticed because it passed suspiciously fast. The fix
included an assertion on the minimum number of outputs, so an idle script now fails.
The same test's first real run found a genuine bug (question 3).

### 3. Where does a node's randomness come from, and what went wrong with it?

**What.** `core.NewRand(seed)` (`internal/core/types.go`), owned by the node. Topic ids,
member ids and election jitter all come from it. Each start of a node is a new
incarnation: a boot counter is read from the `node` file, incremented, made durable and
mixed into the seed before the stream is used (`boots` in `Node.Start`,
`internal/core/node.go`). The real server seeds from the operating system
(`seedFromOS`, `internal/server/seed.go`); the simulator from the run's seed.

**Why.** Seeded randomness is what makes replay possible; the incarnation is what makes
seeded randomness safe across restarts.

**Where it broke.** Entry 1. Before the boot counter, a restarted node reseeded from the
same value, replayed the same stream and generated a topic id it had already used. Two
live topics shared a directory and deleting one removed the other's files. No real client
would ever have seen it (the real server seeds from the OS); a simulator with fixed seeds
would have hit it constantly. Besides the counter, new ids are now checked against live
and in-flight topics (`Node.newTopicID`, `handlers_admin.go`) and the metadata state
machine refuses a duplicate id. Producer-id blocks carry the same `Boot` number
(`kmsg.MetaProducerIds`, `cluster.go` and `metadata.go`), so a block requested by an
earlier incarnation is never handed out by a later one.

### 4. How does group commit work, and what made it faster?

**What.** The host feeds the core every event that is ready, then calls `EndBatch` once.
Appends made while handling those events are written but not synced; `EndBatch` commits
each dirty partition (`partition.commit`), syncing once under `--fsync always`, and
`partition.advance` moves the high watermark and completes the waiting produce and fetch
requests (`produceWait`, `commitWait`, `pendingOp` in `internal/core/partition.go`).
Handlers never answer a write inline; they register a waiter.

**Why.** Many produce requests share one fsync with no extra machinery, and the same
handler code works for one node (quorum of one) and for Raft: only what moves the high
watermark changes (`partition.quorumCommit` in a cluster).

**Where it stopped being true, and the fix.** The first benchmark showed Heartwood's own
default producing at a fifth of its `--fsync never` rate (`docs/DESIGN.md` 13.2). The
server handed a connection's next request to the core only after the previous one was
answered, so each request of a producer waited for its own fsync and group commit had
nothing to group. `Server.pump` (`internal/server/server.go`) now lets a run of
consecutive Produce requests through together (up to `maxInFlight`, 8), because a produce
only needs to be appended after the one before it, not to see it committed; every other
request still waits, and answers still go back in request order. With `--fsync always`
that took the producer from 33,700 to 76,640 records/s (x2.27). A second change (one
write call per batch of events) gained about 4% with overlapping ranges, which this
benchmark cannot tell from noise, so it was not merged (`DESIGN.md` 13.3).

## Storage

### 5. What happens when a node restarts after a crash?

**What.** `storage.Open` (`internal/storage/recover.go`) first finishes any announced
truncation (question 7), then recovers each segment (`Log.recoverSegment`): the last
segment is scanned batch by batch (`Log.scan`) with CRC checks, and the first batch that
fails ends the log; everything after it is cut. A sealed segment that is damaged is an
error, not something to repair by guessing. Indexes are reloaded if they agree with the
segment (`Log.loadIndexes`) and rebuilt otherwise.

**Why the extra checks.** Kafka's batch CRC starts at the attributes field; the base
offset and the partition leader epoch before it are deliberately unprotected so that a
broker can rewrite them (entry 2). A flipped bit there passes the CRC. Recovery therefore
also requires offsets to be contiguous and each batch's epoch to be the one the epoch
table gives for its offset, which needed a new invariant (a batch is only appended under
a started epoch) and changed `Log.Append` to take no epoch argument.

**Where it broke.** That cross-check made a small file able to destroy a log (entry 10):
a lost or half-written `epochs` file would have cut valid, synced batches. The table now
ends with a CRC-32C; a missing or damaged one is never trusted, recovery uses only the
checks that need no table and then rebuilds it from the batch headers (`Log.loadEpochs`,
`Log.rebuildEpochs`, `internal/storage/epochs.go`; `TestDamagedEpochTableNeverCostsData`
damages it five ways). And recovery once spent its time clearing memory (entry 8): every
scan allocated a 1 MiB buffer whatever the segment's size; a CPU profile showed
`memclrNoHeapPointers` on top, and sizing the buffer to the segment took the test from
16.7 s to 0.44 s (entry 8).

### 6. How do you test crash safety without pulling the power?

**What.** `storage.MemFS` (`internal/storage/memfs.go`) tracks, per file, which bytes are
synced. `MemFS.Crash(rnd, torn)` keeps the synced part and an arbitrary part of the rest
(with garbage after it if `torn`). Directory entries are durable only once their parent
directory is synced (`MemFS.SyncDir`); a crash may take an unsynced directory and
everything in it. The recovery test damages random tails and checks four properties over
60,000 trials on the simulated disk and 240 on real files
(`TestRecoveryAfterTailDamage`, `TestRecoveryAfterTailDamageOnRealFiles`); with checksum
validation disabled it fails, as it must (`TestRecoveryCheckerCatchesAPlantedBug`).

**Why.** A crash test on real hardware is slow and gives the same few outcomes; a model
of the disk can produce every interleaving of synced and unsynced state from a seed.

**Where it broke.** Entry 9, found in review and not by a test: `storage.Open` synced a
new log's own directory but never its parent, so on a real disk a crash could remove a
freshly created partition directory together with segments that had been synced and
acknowledged. No test could see it, because MemFS treated directories as durable the
moment they were made. The model was fixed first, and 1,046 of 2,000 storage crash trials
failed at once (entry 9); then the code (sync the parent on create, sync the root after creating
`topics/`), and both went back to zero. The lesson: a simulated disk only finds the bugs
it is honest enough to model.

### 7. Why is truncation the hardest storage operation?

**What.** A follower that finds a conflict drops the end of its log with
`Log.TruncateToPosition` (`internal/storage/log.go`): remove later segments, cut one
file, rewrite the epoch table. Before touching anything it writes the target atomically
to a marker file named `truncating`, and `storage.Open` finishes a truncation it finds
announced (`finishTruncation`) before it trusts any segment.

**Why.** The intermediate states of a truncation are not cuts of any log, so no ordering
of the steps is safe by itself; a redo marker makes the operation all-or-nothing.

**Where it broke.** Entry 15. `Log.TruncateTo` had existed since milestone 1 for Raft and
nothing had ever called it. Before any replication code existed, truncation got the test
the compaction code already had: stop the simulated disk after every single operation, crash, reopen
(`TestTruncationInterruptedAtEveryStep`, `internal/storage/position_test.go`). The third
stopping point would not reopen: the removed segments came back (not yet durable) and
the cut segment was left at an arbitrary length, so recovery saw damage in a segment that
was not the last. A follower in milestone 3 would have hit it the first time it crashed
while dropping a deposed leader's entries.

### 8. Tell me about a flaky test.

**What happened (entry 12).** `internal/server` failed about one full-suite run in four,
never alone: `rename node.tmp node: The process cannot access the file because it is
being used by another process`. A 40-line probe with none of Heartwood's code (write,
sync, close, rename, 4,000 times under load) failed 1 time in 4,000 on each of two disks,
and every failure succeeded on retry. On Windows a file cannot be renamed while another
process holds it open without delete sharing, and scanners and indexers open fresh files.

**Why it was fixed in the product.** A broker that fails a partition because a scanner
looked at a file is wrong, so this is not a test problem. `retryTransient`
(`internal/storage/osfs_windows.go`, the host side, never the core) retries a rename or
removal for at most two seconds and only for the two error codes a foreign handle
causes, which is what Go's own toolchain does. `TestRenameWaitsOutABriefForeignHandle`
holds the destination open for 150 ms (the test's own constant) and requires success, then holds it for good and
requires an error after the bound; it failed before the fix.

**How sure.** The suite then ran 12 times in a row clean, where before it failed 2 runs
in 8 (entry 12). If nothing had changed, 12 clean runs would have had about a 3% chance.
That is strong evidence, not proof.

## Replication

### 9. How does replication work? What is a "position"?

**What.** Every partition, the metadata log and each `__consumer_offsets` partition is
its own Raft group (`internal/core/raft.go`). The log is Kafka's log; Raft's terms are
Kafka's leader epochs, and a new leader's term starts with a zero-width marker in the
epoch table rather than a no-op record. A position is a cut (offset, epoch);
`Log.Holds(offset, epoch)` asks whether a log contains it, using only the epoch table, no
bytes. `partition.sendAppend` sends the previous position and the entries; a follower
(`partition.handleAppendRequest`) that does not hold the previous position answers with
the end of its newest epoch at or below the one asked about (OffsetForLeaderEpoch's
question), and the leader steps back to `partition.commonPosition`.
`partition.quorumCommit` takes the highest position a quorum holds durably, counting it
only once its epoch is the leader's own term.

**Why.** Keeping Kafka's on-disk format and making terms equal leader epochs means the
files stay readable by Kafka's tools (entry 7) and compacted logs can replicate, because
"holds" never compares bytes (`DESIGN.md` 6.2, 6.6).

**Where it was subtle.** A follower truncates only on a real conflict: entries it already
has are skipped, so a duplicated or reordered message from the same leader never shortens
a log the leader may already have counted (`TestDuplicateOrOldAppendNeverShortensTheLog`).
And entry 18: a follower remembered the position to acknowledge and the round number to
echo, and cleared neither when the term changed. A follower that had served a leader at
round 500 answered "round 500" to a new leader at round 4, which would have passed every
read barrier at once; and an answer could carry an old, longer position after a
truncation in the same batch. Both are hand-driven tests now
(`TestFollowerDoesNotEchoAnEarlierLeadersRound`,
`TestFollowerAcknowledgesWhatItHoldsAfterTruncating`). 9,000 clean simulator seeds had
not found either; they were found by reading the code.

### 10. How are leaders elected, and how does a leader know it still leads?

**What.** Standard Raft plus pre-vote (a node asks whether it would win before it
increments its term, so a node cut off and returning does not depose a healthy leader)
and check-quorum: in `partition.heartbeat` a leader counts the peers that have answered
within `2*electionBase()` and calls `becomeFollower(-1)` if that is not a quorum. A
topic's first leaders are not left to timeouts: applying the topic-created record makes
one replica, chosen from the topic id and partition index, start an election at once.

**Why.** Pre-vote prevents term inflation and needless elections after a partition heals;
check-quorum stops clients waiting on a leader that can no longer commit.

**Where it is not enough.** Check-quorum relies on the leader's clock. Question 11.

### 11. What is the read barrier, and why did it need a new kind of fault?

**What.** `partition.readBarrier` (Raft's ReadIndex) calls back with true only once a
quorum has answered a message sent after the read arrived; `partition.checkReads` matches
answers to reads by round number. It guards OffsetFetch (`handleOffsetFetch`,
`internal/core/handlers_groups.go`), a fetch asking beyond the end of the leader's log
(`handleFetch`), and a produce about to be refused for its sequence numbers
(`handleProduce`, `internal/core/handlers_data.go`).

**Why.** Without it a deposed coordinator that does not yet know it is deposed can answer
with an offset older than one already acknowledged by its successor.

**Where it broke, three times.** First, the planted bug that removes it
(the `core.Config` flag `TestPlantNoReadBarrier`) was caught in no run: with working
clocks a cut-off coordinator steps down after two election timeouts, while its successor
needs at least one election timeout to be elected and then has to commit its marker and
load the groups before it acknowledges anything, so the old one is gone before there is
anything newer than what it remembers (entry 20). The
simulator gained a fault in which a node's clock stands still while it keeps handling
messages (`World.nodeTime`, `World.StallClock`, profile `clocks-3`), plus a client that
reads from every node (`hunter`, `internal/sim/clients.go`). The bug is now caught in 97
of 500 `clocks-3` seeds, always by invariant 4, and the unmodified broker passes.
Second, the first campaign with stalled clocks found the broker wrong (entry 21): a
leader whose clock had stopped told a reader `OFFSET_OUT_OF_RANGE` (true of its own
shorter log, false of the partition) and twice told an idempotent producer
`OUT_OF_ORDER_SEQUENCE_NUMBER`, which a real producer treats as fatal. Both verdicts now
wait for the barrier and answer `NOT_LEADER_OR_FOLLOWER` otherwise. The design document
had said a stale leader's answers are "stale but never wrong"; that was written from the
armchair. Third, entry 18 above. The seeds that once failed are kept in `TestSeedsThatOnceFailed`
(`internal/sim/debug_test.go`), each labelled with what it exposed: the three broker bugs
(clocks-3 seed 9119, `OFFSET_OUT_OF_RANGE`; seeds 9300 and 9851,
`OUT_OF_ORDER_SEQUENCE_NUMBER`), the six simulator inbox-ordering faults of entry 21, and
entry 19's admin-client seed, ten in all. With the broker fix reverted, the three broker
seeds fail again and the others do not.

## Consumer groups and producers

### 12. How are committed offsets stored, and how did compaction lose them?

**What.** Offset commits are records in `__consumer_offsets` in Kafka's own formats
(`protocol/definitions-coordinator/`), and Kafka's `kafka-dump-log --offsets-decoder`
reads them. `Node.compactOffsets` (`internal/core/groups.go`) drops a commit superseded by
a newer one for the same key, using `Log.Compact` (`internal/storage/compact.go`), which
replaces a segment atomically through a synced side file.

**Where it broke (entry 13).** `TestCommittedOffsetsSurviveACrash` commits, compacts,
crashes at a random point and requires every acknowledged commit back. Seed 30: the
coordinator noted a key's latest offset when it appended the record, so compaction
dropped the older durable record while the newer one was still unsynced; the crash lost
both. Fixed to note it only on commit, and seed 75 failed the other way: a sealed segment
can hold durable but uncommitted records, compaction saw one whose key's noted offset was
still the older one, judged the new record stale and dropped it, a moment before it was
acknowledged. The rule now in the code: compaction only judges records below the high
watermark, using only committed knowledge (`if offset >= p.hw` in `compactOffsets`).

**Limit.** The design for compacting replicated offsets partitions is written
(`DESIGN.md` 6.6) but not switched on: until the simulator campaign is green with it,
compaction runs only in single-voter groups (`compactOffsets` skips the others), so in a
cluster the offsets log grows (`DESIGN.md` 14).

### 13. How does the idempotent producer give exactly-once appends?

**What.** `partition.checkSequence` (`internal/core/producers.go`) keeps per-producer
state for the last batches: a retried batch that matches one already appended is answered
with its original offsets and not appended again; a gap is
`OUT_OF_ORDER_SEQUENCE_NUMBER`; a newer producer epoch must start at 0. The state is
rebuilt from the batch headers on restart (`partition.rebuildProducers`;
`TestSequenceStateSurvivesRestartAndCrash`). Producer ids
come in blocks allocated through the metadata log (`Node.handleInitProducerId`).

**Evidence.** 300 single-node trials with crashes: every sequence in the log exactly once
and in order; with deduplication switched off (the test-only `core.Config` flag
`TestPlantNoDedup`) the same checker fails
in 100 of 100. In the cluster simulator `no-dedup` (the same flag) is caught in 1,940 of 2,000 runs. A
franz-go idempotent producer stays connected through a hard kill of the broker with every
record exactly once, on Kafka and on Heartwood.

**Where a subtle case hid.** `TestRetryInTheSameBatchOfEventsWaitsForTheCommit`: a retry
arriving in the same batch of events as the original must wait for the original's commit
rather than be answered as a duplicate of something not yet durable.

### 14. What was the simulator's first real catch?

**What (entry 16).** On 2 of 25 seeds of the five-node profile: "the committed offset
read back is 0, but 2 was acknowledged before the read was sent", with no bug planted.
The reader had asked a node that had just restarted and whose metadata image did not yet
contain `__consumer_offsets`. The single-node path for "the offsets topic does not exist"
answers "no error, nothing committed": right on one node, wrong in a cluster where it
only means this node is behind. It now answers `COORDINATOR_NOT_AVAILABLE` unless the
node is alone (`handleOffsetFetch`, `Node.coordinatorCheck`).

**Why the simulator found it in minutes.** Its readers do not only ask the node they
believe is the coordinator, as a client with stale metadata would not; and invariant 4 is
judged against what the client was told before it asked, not against the broker's state.

## The simulator

### 15. How does the cluster simulator work?

**What.** `internal/sim/sim.go`: a `World` with an event queue ordered by (virtual time,
sequence), real `core.Node`s on `MemFS` disks, in-memory links, and simulated clients
(admin, producers, fetchers, committers, the hunter; `clients.go`). `World.deliver`
hands a node its event and, with a coin flip from the seed, more events due for it at
the same instant, then calls `EndBatch`, so both small and large batches are exercised.
Faults are drawn from the seed (`World.scheduleFault`): crashes with lost or torn
writes, partitions, loss, duplication and delay of messages, slow disks, stalled clocks.
After the fault phase `World.Finish` heals everything, waits for convergence and judges
seven invariants, plus an eighth catch-all for a node that failed an internal check (`checker.go`: `World.judge`, `World.finalReads`,
`World.checkPrefixes`; leaders per term and crash forgetting are checked as they happen).

**Result.** 40,000 seeds over four profiles, about 39.6 million client operations and 32.4
million faults: no invariant violation and no failure to converge.

**Where the simulator itself was wrong.** Twice the broker was right and the simulator
was not. Entry 19: one seed in 30,000 "did not converge"; the topic existed everywhere,
but the simulated admin client gave up when the fault phase ended, after thirteen terms
in eight seconds had lost every answer. A real admin tool retries; the client was fixed
and the campaign rerun in full. Entry 21: two overlapping slow-disk pauses could hand a
node two requests in the opposite order to their arrival, which no real process does to
its inbox; a paused node now has an ordered inbox (`simNode.inbox`, `World.draining`).

### 16. How do you know the checker can catch anything?

**What.** Seven bugs are planted behind test-only flags in `core.Config` (`TestPlant*` in
`internal/core/node.go`) and run over the campaign's first 500 seeds of each profile
(`TestPlantedBugs`). `ack-before-quorum` is caught in 89.8% of runs, `no-dedup` in 97.0%,
`vote-any-log` in 60.0%, `ack-before-sync` in 50.0% (every run of the two profiles that
crash nodes, `crashes-3` and `everything-5`, and none of the two that do not, which is
right: without a crash an unsynced acknowledgement is harmless).

**The rows that are low, and why they stay.** `commit-old-term` is caught in 0 of 2,000:
a new leader's marker always travels in the same message as the older entries it
protects, so the rule the flag removes never decides anything in this design; the build
tried sending entries in smaller messages and it still did not bite (entry 17). `no-term-check` is caught in
6.1%: a leader without a quorum steps down within two election timeouts, so a stale
leader rarely lives long enough to be believed. `no-read-barrier` is 5.2%, nearly all in
`clocks-3`. A table in which every planted bug scores 100% would say more about the
choice of bugs than about the checker.

**The broader lesson (entry 18).** A clean campaign is evidence about what the campaign
reaches, not about what it does not: the two follower bugs in question 9 survived 9,000
clean seeds.

### 17. How does the browser build stay identical to the native one?

**What.** `cmd/simwasm` builds `internal/sim` for `GOOS=js GOARCH=wasm` and installs one
global, `heartwoodSim`, whose functions take and return JSON strings (`web/API.md`). A
session (`internal/simapi`: `simapi.New`, `Session.Call`) is a pure function of seed,
profile, planted bug and the input log, the calls that change the run; read calls change
nothing (`TestReadsChangeNothing` makes every read between every input and compares
hashes), and `simapi.Replay` rebuilds a session from its log. `World.RunFor` delivers
every event due within the span and then sets the clock to its end, so cutting a script
into slices of 7, 50 or 500 virtual ms gives the same hash.

**Why these choices.** Seeds are decimal strings and hashes hex strings because a
JavaScript number cannot hold 64 bits exactly. The tracing added for the page never draws
from the world's random source, never schedules an event and never writes to the hash;
`TestGoldenRuns` (`internal/sim/golden_test.go`) pins hashes recorded at `ee3399a`, whose
simulator and core are byte-identical to those of `a1444f0`, where the campaign report was
made, so any instrumentation that changed a run would fail it.
`scripts/wasm.sh` plays `web/test/scenarios.json` natively (`cmd/simreplay`), then Node
replays every input through the API (`web/test/determinism.mjs`) and compares every
result: 9 of 9 identical.

**Limits.** The check runs on this Windows laptop and in the `wasm` CI job on Linux,
where it also gave 9 of 9 the same (`reports/wasm-ci.json`). The demo page itself is
checked by `scripts/web-e2e.sh` in headless Chromium: 6 of 6 runs played through the
page give the same hash and verdict as the native replay (`reports/web-e2e.json`). There are no browser timings, because
timings in this project go only through `scripts/bench.sh`. The build is 6.9 MB (1.8 MB
gzipped), mostly the generated codec and `fmt`. Node's bundled `wasm_exec_node.js`
reported a deadlock when the Go program parked waiting for calls, so the test drives
`wasm_exec.js` itself and ends with `process.exit`.

## Operating it

### 18. How do health and readiness work, and why are they shaped that way?

**What.** The admin listener (`internal/server/admin.go`) serves `/healthz`, `/readyz`,
`/metrics` (Prometheus text, `metrics.go`) and the console. Anything that reads the
core's state goes through `Server.inspect`, which sends a closure to the loop goroutine
as an event and waits for it, with a timeout (`errBusy` after 3 s for a snapshot). Ready
(`snapshot.readiness`) means every Raft group on the node has a known leader, none has
failed, and any group this node leads has committed its first entry.

**Why.** The core is single-threaded and not safe to read from another goroutine; adding
locks would break the design for the sake of a status page. The readiness rule is what a
rolling restart must wait for: a node that is up but has not rejoined its groups would
let the next restart take a quorum away. The Kubernetes StatefulSet starts pods in
parallel and publishes not-ready addresses, because the brokers must find each other to
elect leaders before any of them can be ready; `--node-id auto` takes the id from the
pod's ordinal.

**Limits, plainly.** "Has a known leader" is weaker than "has caught up": a restarted
node can be ready while its log is still behind, and the rollout then takes the next
node away. Raft keeps that safe (a lagging node cannot win an election against a more
up-to-date log), but not necessarily quick. The rule was not the cause of the stall in
question 20; in one traced run it even held the rollout back while a dead peer link
existed. What it still does not check is that every peer can reach the restarted node.

### 19. What did the container and Kubernetes jobs actually show?

**What.** Five CI jobs (`.github/workflows/ci.yml`), each calling a script that writes a
report. `image` (`scripts/ci-image.sh`) builds the `Dockerfile`, a static binary on a
distroless base, and runs it alone: 13.0 MB, user 65532, and 7 of 7 checks pass,
including the Docker health check, which runs `heartwood probe` because the image has no
shell (`reports/image-ci.json`). `compose` (`scripts/ci-compose-smoke.sh`) starts the
three nodes of `deploy/compose.yaml` and runs `hw-smoke smoke` inside their network:
1,000 records produced and consumed in a group, none missing or duplicated, 12 of 12
Raft groups with a leader (`reports/compose-ci.json`). `quickstart` runs the README's
commands as written (14 commands, 51 s in run 48057278539, `reports/quickstart-ci.json`).

**The Kubernetes test, exactly.** `scripts/ci-k8s-rolling.sh` creates a kind cluster: one
Docker container on the CI runner playing a single Kubernetes node. It applies
`deploy/k8s/heartwood.yaml` (a 3-replica StatefulSet, headless service, PDB of one),
starts `hw-smoke rolling` as a Job in the cluster (`deploy/k8s/rolling-test-job.yaml`,
code in `matrix/smoke/main.go`, function `rolling`), lets it produce at 100 records/s
with `acks=all` and consume in a group for 20 s, then runs `kubectl rollout restart`.
The StatefulSet replaces pods one at a time, highest ordinal first, each only once the
previous one passes the `/readyz` readiness probe. The client watches each broker's
`heartwood_start_time_seconds` until all three have changed and are ready, then reads the
topic back independently. In run 48057278539 (at `7f23655`, with the fixed peer links):
3 pods replaced, 5,315 records acknowledged, 0 lost, 0 duplicates, longest gap between
acknowledgements 5,531 ms (`reports/kubernetes-rolling-ci.json`). Every recorded run of the
job is committed as a report, and the README's footnote 25 lists them with their gaps.

**What it is not.** Not a production cluster: one machine, two CPUs, no real network
between nodes. Not an upgrade: `rollout restart` brings back the same image. Until
`99a2d9e` not an availability test either: the verdict was about loss and duplicates
only, which is why the next question could happen inside a passing run; since then the
client also fails a run in which acknowledgements stop for more than 20 s.

### 20. The Kubernetes rolling restart passed. Was it free of downtime?

**Not at first.** In the `kubernetes` job's first run (47996516515) no record was
acknowledged for 73,211 ms (`reports/kubernetes-rolling-ci-47996516515.json`,
`longest_gap_between_acks_ms`; `acks_per_10s` `[999, 999, 834, 0, 0, 0, 0, 0, 0, 0,
7770]`), and `kubectl rollout status` showed all three pods unready for about 70 s from the
moment the third pod was replaced. Nothing was lost; the test passed because it checked
only loss and duplicates. The client was not miscounting: it sends on a ticker with
asynchronous `Produce` calls and stamps the acknowledgement callback, `records_sent` kept
growing through the gap, and Kubernetes' own readiness view agreed.

**The cause: a peer link that never read.** `peerSend` (`internal/server/peers.go`) used
its connection only to write, so it learned of a dead peer only when a write failed. On
Kubernetes a replaced pod's process exits (the kernel sends a FIN) and then its network
namespace is deleted; after that, packets to the old IP are neither acknowledged nor
refused. A node with nothing to send to that peer kept the link in CLOSE-WAIT as if it
were up. When the next pod was replaced, the two survivors needed that link for their
votes, and the votes went into a send buffer that took about a minute to fill before the
5 s write deadline closed it.

**The evidence chain, in order.**
1. Make the run explain itself without changing behaviour (`99a2d9e`): broker logs for
   every link up and down, the client's per-second `/readyz` reason and DNS answer, pod
   logs kept on success, and `ss` inside each pod's network namespace once a second.
2. Repeat the rollout in CI (`k8s-stall.yml`). The unfixed build did not stall in
   15 repetitions, but in 14 of them a node kept a link to a
   replaced pod's old IP for 8 to 67 s, and the rollout waited up to 68 s for a pod
   (`reports/kubernetes-stall-before-*.json`, `evidence.reps[*].stale_links`). One trace
   (entry 26; the Send-Q peak is `evidence.reps[0].stale_links[0].max_send_q` of
   `reports/kubernetes-stall-before-48017438462.json`):
   at 41.876 s heartwood-1 exits; at 42.0 node 3's link to its old IP is CLOSE-WAIT; Send-Q
   climbs to 82,514 bytes with retransmissions backing off; at 57.1 the write deadline
   fires (`i/o timeout`); 0.2 s later the redial gets the new IP.
3. Rule out DNS: the client's lookups gave "no such host" while no pod existed and the
   new IP within about a second; kind's CoreDNS disables caching for `cluster.local`.
4. Explain why most runs did not stall: if the node holding the dead link leads a group,
   it fills the buffer fast with heartbeats and the new node stays unready (its leader
   cannot reach it), so the rollout waits. If it leads nothing, the new node is ready at
   once, the third pod goes, and the survivors cannot vote. That step is inferred: the
   stalled run kept no logs.
5. Reproduce it on the laptop (entry 26): `TestRollingRestartWhenReplacedPeersVanish` puts a TCP
   proxy on every link that makes a stopped node's links vanish like a deleted pod's IP.
   On the old code it fails (silence 5 of 5; FIN-then-silence 4 of 8, mostly at the third
   stop, the survivors never electing).

**The fix** (`38fbe41`). The receiver sends a one-byte ping every quarter of an election
timeout (`pingPeer`); the sender reads its link (`watchLink`), so a FIN or reset ends it at
once and a silence of one election timeout ends it too, and it redials without anything
to send. The peer magic is unchanged, so old and new nodes interoperate during an
upgrade. The core and simulator were untouched.

**Evidence it holds.** The laptop test passed 13 of 13 runs (entry 26). In CI, 16 repetitions of the
fixed build over two runs: no link kept past its peer's close (against 14 of 15 before),
0 lost, 0 duplicates, none over the bound, and the rollout no longer stalls on a
leaderless group (one step of 10 s or more in 32, a slow container start, against 10 in
30 before, up to 68 s).

**The bound, and the number that got worse.** The Job now fails if acknowledgements stop
for more than 20 s (`-max-gap`). One leader loss costs the client about 11 s at most:
election timeout up to 2 s, a split vote up to 2 s more, a dead link noticed within 1 s,
franz-go's 5 s metadata refresh floor and about 1 s of backoff. The first bound was 15 s,
budgeting one loss. Then the fixed build's longest gap came out at 10.2 s, twice the
unfixed build's 5.3 s. It was first read as two leader losses, since two pods were
replaced inside it (the message of `b1ebefc` says so); the elections say otherwise: the produce partitions lost their leader once and
had a new one within 1.6 s, and the client stayed stuck 8.7 s more. The timing matches
franz-go's 10 s default dial timeout against the replaced pod's address, which had become
a black hole; the client logs no dials, so that is inference. It is not caused by the fix,
and 1 of 16 against 0 of 15 says nothing about a trend. It did show the budget was thin:
the 10 s dial uses almost all of one loss's 11 s, and most rollout steps take about 4 s,
so a second loss could land in the same gap. So the bound budgets two losses, derived, not
observed: 11 s plus one 4.7 s step, 15.7 s, plus a quarter for the 2-CPU runner. A third
loss in one gap (about 20.4 s), or a slower step that still chains (up to about 22 s),
is what it does not cover; neither has happened in 16 repetitions. (The 1.6, 8.7, 15.7,
20.4 and 22 s figures are entry 26's: times read from the broker events around the gap,
and the bound's arithmetic.) Restart time is
deliberately not in the budget: the readiness gate exists so that two nodes serve
throughout.

**What is still open.** The 73 s stall itself was not reproduced on
Kubernetes; its last step rests on the mechanism observed in the other runs and on the
laptop reproduction. Readiness still does not check that every peer can reach a restarted
node; the fix shrinks that window to about a second, not to zero.

### 21. How was Heartwood compared with Kafka, and what does the comparison not show?

**What.** One node against one node on the development laptop, Kafka's own perf tools
with identical arguments, five interleaved runs of 1,000,000 records of 1 KiB, medians
with ranges (`scripts/bench.sh`, `reports/bench.json`). With `--fsync never` Heartwood
produced 174,795 records/s at `acks=1` against Kafka's 98,697, a ratio of 1.77; it
started in 29 ms against 3,803 ms and idled in 8 MiB against 346 MiB.

**What makes it fair or not.** Kafka by default does not fsync per batch, so it is
compared with `--fsync never`: page-cache durability on both sides. With Heartwood's
own default, `--fsync always`, it is slower than Kafka's default: 73,828 records/s.
Kafka's heap was capped at 512 MiB (the setting used for it everywhere on this 16 GB
laptop), Windows is not its home platform, and the workload is one partition, one
producer, one consumer, which does not use Kafka's ability to scale across cores. The
consumer figures are a tie, probably limited by the tool. The laptop was not quiet: 9 of
15 sessions started above the 15% load bar, and the README prints every session beside
its load.

**Where the benchmark itself went wrong.** Entry 24: the harness waited for a quiet
machine inside the lock that serialises timing work on the laptop, so a five-run series
held it for two hours and blocked another benchmark; `scripts/bench.sh` now works in
slices of at most 25 minutes and waits outside the lock. Entry 22: the first "broker
crash" while profiling was Go 1.27.4's CPU profiler on Windows faulting inside
`runtime.profileLoop` while walking a thread in a file sync; no Heartwood frame was
involved, and profiles were taken with `--fsync never` from then on.

### 22. How do you test compatibility with real clients?

**What.** A matrix (`matrix/`): six unmodified clients (Kafka's Java tools, franz-go,
Sarama, confluent-kafka-python, kafka-python, KafkaJS) times 18 operations, each run
against Apache Kafka 4.4.0 as the oracle and against Heartwood, with an independent
reader checking what is stored rather than trusting the client. 105 of 108 cells pass
(three are not applicable); 12 of them run their Kafka leg only in Linux CI.

**Why an oracle.** A cell that fails against real Kafka is a broken test, not a broken
broker, and the matrix reports it as such (`invalid_fails_on_kafka`).

**What it caught.** Entry 3: librdkafka silently stopped compressing with LZ4, because it
infers features from advertised API keys and keys LZ4 off FindCoordinator, which
Heartwood did not serve yet; the client reported success and only the reader checking the
stored codec bits noticed. Entry 7: `kafka-dump-log` rejected every index file, because
Kafka keys an index entry by the last offset of the batch and Heartwood used the first;
lookups worked either way, so no test of Heartwood's own could have seen it. Entries 4,
5 and 14 were the harness: killing Oracle's `java` launcher stub left the JVM running
(the harness now starts `<java.home>/bin/java`, `matrix/runner/brokers.go`); seed records
dated 2023 made Kafka's retention delete a segment, which on Windows shuts Kafka down;
kafka-python needs each group member polled on its own thread.

**The one that could not be reproduced (entry 23).** A Sarama `acks=0` cell lost all 500
records once against Kafka in CI. From Kafka 4.4.0's source: `BrokerMetadataPublisher`
publishes the new topic's metadata before creating the partition, and in that window a
produce with `acks=0` makes `KafkaApis` close the connection silently. The harness now
waits until every partition answers an offset lookup (`waitWritable`,
`matrix/runner/ref.go`). 240 attempts on the laptop never reproduced the failure, so the
cause is argued from the source and the shape of the failure, not shown. 48 of 48 local
runs (entry 23), and every CI run since the fix (as of run 48057278539 on 2026-12-08, the
six `acks=0` cells passed against Kafka in all twelve, 47563567289 to 48057278539), are
evidence the wait does no harm, not proof the race is gone.

**The one that is still open (entry 25).** The three-broker step of the `matrix` job then
failed in three runs (47573844850, and 47996516515 twice): Kafka's node 2 each time, and
once Heartwood's node 2 too, "process exited during start-up". The runner deleted the run
directory, so the dead broker's log was gone and the cause was never captured. Two
changes followed: start-up failures now quote the broker's own log and the job uploads
the run directory on failure (`22c8f29`, `bfe2f9e`); and every fixed port moved from 39xxx
to 29xxx (`c49fc1c`), out of Linux's ephemeral range, on the guess that the kernel had
handed node 2's even-numbered port to an outgoing connection. As of run 48057278539
(2026-12-08) the step has passed in every run since (48003645539, 48006616289,
48009512786, 48014953942, 48053726547, 48057278539; in 48049307889 it did not run, see
entry 27), but the first of them still had the old ports, so the failure was intermittent
anyway. Root cause: unconfirmed. If it comes back, the job's output will now say why.

## Looking back

### 23. What is missing, and what would you do differently?

- **Run only in CI:** the container image, compose file and Kubernetes manifests, eight
  runs each on GitHub's runners as of run 48057278539 (README footnote 25 lists them),
  Kubernetes as a single-node kind cluster. The first rolling restart stalled for 73 s; the cause was found and fixed, but that
  stall itself was never reproduced on Kubernetes (question 20). The matrix job's
  start-up failure is unexplained (question 22).
- **Not built:** compaction of replicated offsets partitions; transactions; zero-copy
  fetch; a three-node head-to-head with Kafka.
- **Single-core core.** To scale past one CPU, the plan in `docs/DESIGN.md` 12 is to
  shard partitions across several cores, each its own deterministic state machine, with
  cross-shard messages as events, rather than to add locks to one core.
- **The simulator's clients are part of the test's reach.** Two planted bugs are rarely
  or never caught, and two real bugs were found by reading. Next would be clients that
  hunt for specific windows (a stale coordinator at the moment of hand-over) rather than
  only random load.

### 24. Was this built with AI, and how do you know the code is right?

Yes, and the README's first section says so: it was built by its owner directing AI
coding agents (Anthropic's Claude, through Claude Code), and the commits carry that
attribution. How I would defend the code: the determinism tests and `detlint`, the storage and
crash tests on a disk model that was itself corrected (entry 9), the simulator campaign
with planted bugs as negative controls, real clients against Kafka as an oracle, and
the build notes, which record where each of those was wrong before it was right.
