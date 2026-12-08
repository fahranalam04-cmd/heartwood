# Build notes: what broke and how it was found

A running record of things that actually went wrong during the build, written down while
fresh. It is the raw material for `docs/INTERVIEW_NOTES.md` (final milestone). Each entry
says what happened, how it was noticed, and what changed. Commit hashes are in `git log`.

## Milestone 1

**1. A restarted node handed a new topic the id of an existing one.**
Found by the determinism script (`internal/core/determinism_test.go`) on its first run,
not by any client test. The node seeds its random source from a configured seed. After a
restart it seeded again from the same value, replayed the same stream, and generated the
same "random" topic id it had generated in its previous life. Two live topics then had
one id, so one directory, and deleting one pulled the files from under the other
(`shutdown: directory topics/ce56...-0 does not exist`). The real server seeds from the
operating system, so real clients would never have shown this; a simulator with fixed
seeds would have hit it constantly. Fix: every start is a new incarnation (a boot counter
in the `node` file, made durable before use, is mixed into the seed); new ids are checked
against live and in-flight topics; the metadata state machine refuses a duplicate id.

**2. The batch checksum does not cover two header fields, and the first recovery test
did not know that.**
Kafka's batch CRC starts at the attributes field; the base offset and the partition
leader epoch before it are deliberately unprotected so a broker can rewrite them. Designing
the recovery test ("corrupt random bytes after the synced point; nothing invalid may
survive") made the gap concrete: a flipped bit in either field passes the CRC. Recovery
now cross-checks both against what the log knows independently: offsets must be
contiguous, and a batch's epoch must be the one the epoch table gives for its offset.
That in turn required a new invariant (I7: a batch is only ever appended under a started
epoch), which changed `Log.Append` to take no epoch argument at all.

**3. librdkafka silently stopped compressing with LZ4.**
The `produce-lz4` cell for confluent-kafka-python passed against Kafka and failed against
Heartwood with "record is stored in a batch with codec 0, want 3". The client reported
success and every record arrived. It was caught only because the test's independent
reader checks the codec bits of the stored batch instead of trusting the client.
Cause: librdkafka decides which features a broker has from the API keys it advertises,
and it keys LZ4 support off the presence of FindCoordinator. Heartwood did not serve
FindCoordinator yet (groups are milestone 2), so librdkafka quietly sent plain batches.
Fix: serve FindCoordinator now; its answer (this node coordinates every group) is already
true on one node.

**4. Killing Kafka did not kill Kafka.**
The harness started the broker with `java ...` and stopped it with a process kill. On
Windows the `java` on PATH is Oracle's launcher stub, which starts the real JVM as a
child; killing the stub left the broker running, and the harness then deleted the data
directory under it. Found from an unexplained `Shutdown broker because all log dirs have
failed` in a run that had "finished". Fix: ask the JVM for `java.home` and start
`<java.home>/bin/java` directly, so the process started is the process stopped; processes
are only ever stopped by the handle the harness holds, never by name.

**5. Test data made the oracle delete data, which crashes the oracle.**
Seed records carried fixed timestamps from 2023. Kafka's retention thread, 30 seconds
after start, judged them older than seven days and deleted the segment. On Windows that
shuts Kafka down (it cannot rename a memory-mapped index), and the rest of the run hung
against a dead broker. Fix: retention is off in the oracle's configuration, seed
timestamps are one hour old, and the runner checks the broker process is alive before
every cell.

**6. A determinism test that mostly tested nothing.**
The first determinism script passed while emitting about 80 outputs per 500 steps. The
script tracked which connections had a request outstanding but only cleared that when a
response came at the end of a batch; responses emitted inside a batch left their
connection "busy" forever, so most steps were skipped. Found by printing the node's
counters out of suspicion at how quickly it passed. Fix: the bookkeeping, plus an
assertion in the test that the script produced a minimum number of outputs, so an idle
script fails instead of passing.

**7. Kafka's own tool rejected Heartwood's index files.**
The design claimed "segment and index files use Kafka's on-disk formats". The first time
`kafka-dump-log` was pointed at files Heartwood had written (`hw-matrix -dump-log`) the
segment files passed and every index file failed: `Index offset: 163, log offset: 180`.
Kafka keys an index entry by the *last* offset of the batch it points at; Heartwood had
used the first. Lookups worked either way, so no test of Heartwood's own could have
noticed. Fixed by adopting Kafka's convention; the check now reads 7 segments, 135
batches and 12 index files clean on every Heartwood leg of the matrix.

**8. Recovery spent its time clearing memory.**
The recovery test took 16.7 s for 1500 trials on an in-memory disk. A CPU profile showed
`memclrNoHeapPointers` on top: every segment scan allocated a one-megabyte read buffer,
whatever the segment's size. Sizing the buffer to the segment made it 0.44 s. It would
have cost real start-up time on a broker with many small partitions.

**9. A new partition's directory was never made durable, and the simulated disk could
not show it.**
Found in review, not by a test. `storage.Open` synced the new log's own directory but
never the parent, so on a real disk a crash could remove a freshly created partition
directory together with segments that had been synced and acknowledged. No crash test
could notice, because MemFS treated directories as durable from the moment they were
made. The model was fixed first: a directory entry is now durable only after its parent
is synced, and a crash may take an unsynced directory with everything in it. With that,
1046 of 2000 crash trials in the storage test failed and the core's crash test failed on
its first seed. Then the code was fixed (sync the parent when a log is created; sync the
root after creating `topics/`) and both went back to zero. Lesson kept: a simulated disk
only finds the bugs it is honest enough to model.

**10. The check added in entry 2 made a small file able to destroy a log.**
Also found in review. Once recovery compared every batch's epoch with the epoch table, a
lost or half-written `epochs` file would have made recovery cut valid, synced batches.
The file now ends with a CRC-32C of its contents. A missing or damaged table is never
trusted: recovery falls back to the checks that need no table, then rebuilds the table
from the batch headers. A test damages the file five ways and requires every batch back.

**11. Smaller things.**
- The confluent-kafka `AdminClient` was a temporary; Python collected it before its
  future resolved (`_DESTROY: Broker handle destroyed`). Real Kafka showed it, so the
  test was wrong, not the broker.
- kafka-python sends tiny batches uncompressed even when a codec is configured, so the
  small "capture" workload needs enough data per batch for the codec cells to mean
  anything.
- `fsync` on this laptop's system disk takes about 21 ms; on the data disk 0.4 ms. Tests
  that sync real files run 50 times slower from the default temp directory.
- Topic deletion against Kafka on Windows was confirmed, not assumed, to shut the broker
  down: the client's delete call succeeds, then the broker fails renaming the directory.
  The Kafka leg of that operation therefore runs in Linux CI only.

## Milestone 2

**12. A test that failed one run in four, and only when the whole suite ran.**
Reported by an independent run: `heartwood/internal/server` failed once under
`scripts/test.sh`, then passed ten times alone. Reproduced by running the full suite
eight times in a row: two failures, both the same line of a different file,
`rename <dir>/node.tmp <dir>/node: The process cannot access the file because it is being
used by another process` (and the same for `clean-shutdown.tmp`). Every atomic file
replace in the broker is write, sync, close, rename; the rename was losing a race with
something outside the process.

To find out whether that something was Heartwood, a 40-line probe did nothing but write,
sync, close and rename a small file 4000 times, with none of Heartwood's code, while the
test suite loaded the machine. It failed 1 time in 4000 on each of two disks with the
same error, and every failure succeeded on a later attempt (within 3 ms on one disk,
160 ms on the other). So it is the platform: on Windows a file cannot be renamed while
any process holds it open without delete sharing, and virus scanners and indexers open
files moments after they are written. The server test does dozens of atomic replaces per
run (the node file, one epoch table per partition, clean-shutdown markers), which is why
it was the one to fail, and load widens the window.

A broker that fails a partition because a scanner looked at a file is wrong, so this is
a product fix and not a test fix. The Windows disk layer (`storage/osfs_windows.go`, the
host side, never the deterministic core) now retries a rename or removal for a bounded
two seconds, only for the two error codes a foreign handle causes, which is what Go's
own toolchain does for the same reason. A test reproduces the situation on purpose: it
holds the destination open for 150 ms and requires the atomic write to succeed, then
holds it for good and requires an error after the bound. It failed before the fix. The
full suite then ran 12 times in a row without a failure, where before it had failed 2
runs in 8 (if nothing had changed, 12 clean runs would have about a 3% chance).

**13. Compaction threw away acknowledged offset commits, twice, for mirror-image reasons.**
Found by the crash test for committed offsets (`TestCommittedOffsetsSurviveACrash`),
which commits offsets, lets compaction run, crashes the node at a random point and
requires every acknowledged commit to still be what OffsetFetch returns.

First failure (seed 30): `acknowledged offset 11, after the crash the broker says -1`.
The coordinator noted "the latest offset of this key" when it *appended* a commit record.
Compaction ran, saw that an older, durable record was superseded, and dropped it, while
the newer record was still unsynced in the active segment. Then the node crashed: the new
record was never on disk, the old one was gone.

The fix was to note a key's latest offset only when its record is committed. That
produced the second failure (seed 75): `acknowledged offset 35, the broker says 29`. A
segment that fills up is sealed and synced at once, so a sealed segment can hold records
that are durable but not yet committed. Compaction looked at such a record, found that
the key's noted latest offset was still the older one (correctly: the new one was not
committed yet), concluded the new record was the stale one, and dropped it. A moment
later it was committed and acknowledged, and it no longer existed.

Both are the same rule seen from two sides, and it is now written into the code:
compaction may only judge records below the high watermark, using only knowledge that is
itself committed. This is exactly what Raft will need in milestone 3 (never compact above
the commit index), and it was found on a single node.

**14. kafka-python stalls a rebalance if you poll it the wrong way.**
The first kafka-python driver ran three group members on one thread, polling each for
50 ms in turn. Against real Kafka the rebalance sometimes took the full 30-second
rebalance timeout and the cell failed one run in three. With each member polling on its
own thread, which is how the library is meant to be used, it settles in seconds. Kafka
showed the problem, so the test was wrong, not a broker.

**15. Truncating a log was not crash-safe, and nothing had ever truncated one.**
`Log.TruncateTo` existed since milestone 1 for Raft's benefit and no single-node broker
ever called it. Before writing any replication code I wrote the test that the compaction
code already had: stop the simulated disk after every single operation of a truncation,
crash, reopen. The third stopping point failed to reopen at all:
`corruption in a sealed segment: valid data ends at byte 444 of 567`. The truncation had
removed the later segment files (not yet durable, so the crash brought them back) and
shortened the segment containing the cut (also not yet durable, so the crash left it at
an arbitrary length). Recovery then saw a damaged segment that was not the last one,
which it rightly refuses to repair by guessing.

No ordering of those steps is safe by itself, because the intermediate states are not
cuts of any log. The fix is a redo marker: the target of the truncation is written to a
small file, atomically, before anything is touched, and `Open` finishes a truncation it
finds announced before it trusts any segment. The same test now passes at every stopping
point, and a follower in milestone 3 would have hit this the first time it crashed while
dropping a deposed leader's entries.

**16. The simulator's first real catch: a node with a stale image said "nothing committed".**
The first campaign over the five-node profile reported, on 2 of 25 seeds,
`4: group sim-group-2: the committed offset read back is 0, but 2 was acknowledged before
the read was sent`. No planted bug was switched on. The simulated reader had sent its
OffsetFetch to an arbitrary node, as a client with stale metadata would, and that node
had recently restarted: its metadata image did not yet contain `__consumer_offsets`.
The single-node code path for "the offsets topic does not exist" answers "no error,
nothing committed", which is right on one node and wrong in a cluster, where the same
observation only shows that this node is behind. It now answers
`COORDINATOR_NOT_AVAILABLE` unless it is the only node.

Two things made the simulator find it within minutes of existing: the readers do not
only ask the node they believe is the coordinator, and invariant 4 is stated against
what the client was *told* before it asked, not against the broker's own state.

**17. Two planted bugs the checker barely sees, and why that is a finding and not a gap.**
Seven bugs are planted behind test-only flags. Five are caught often, each by the
invariant it was written to break. Two are not. Removing the "commit only in your own
term" rule is never detected: in this design a new leader's marker is sent in the same
message as the older entries it protects, so a follower's acknowledgement always covers
both, and the rule is never the one that decides. I tried to make it bite by sending
entries in small messages; it still did not. Removing the term check from replication is
caught in only a few runs in a hundred: a leader that cannot reach a quorum steps down
within two election timeouts, so a stale leader rarely lives long enough to be believed.
Both rows stay in the README table with their real rates. A table of planted bugs in
which everything scores 100% would say more about the choice of bugs than about the
checker.

A third row joined them in the final run. `no-read-barrier` had fired in a few early
runs; after the stale-image bug of entry 16 was fixed it fired in none of 1,500. Those
early detections had been the other bug showing through. The barrier's real failure
needs a deposed coordinator to be asked at the right instant, and the simulated clients
do not hunt for that. That is a gap in the simulator's clients, stated as one.

**18. Two bugs 9,000 clean simulator seeds did not find, found by reading.**
A review of the follower code before the long campaign turned up state that outlived
the leader it belonged to. A follower owes its leader an answer at the end of the batch
of events, and remembered two things for it: the position to acknowledge and the round
number to echo (the leader's read barrier waits for answers to messages it sent *after*
a read arrived, and tells them by round number). Neither was cleared when the term
changed.

So, first: a follower that had served a leader whose counter stood at 500 answered
"round 500" to a new leader whose counter stood at 4, and the new leader would have
taken that for an answer to messages it had not sent yet: every OffsetFetch barrier
passed at once, and a deposed coordinator could have served a stale offset, which is
precisely what the barrier exists to prevent. Second: if messages from the old and the
new leader arrived in the same batch of events and the second made the follower
truncate, the answer still carried the old, longer position, to a leader that might
count it.

Both are now tests that drive one follower by hand (`internal/core/raft_test.go`), and
both failed before the fix. The simulator had not caught either: the first needs a stale
coordinator to be asked at exactly the wrong moment (the planted `no-read-barrier` bug
itself fires in only a few seeds in a hundred), the second needs two leaders' messages
in one batch. A clean campaign is evidence about what the campaign reaches, not about
what it does not.

**19. One seed in 30,000 "did not converge", and it was the simulator's own client.**
The first full campaign (10,000 seeds of each of three profiles, at 7e8b947) found no
invariant violation and one run that did not converge after healing: seed 6256 of the
five-node profile, reported as "the data topic was never created". Reproducing that seed
with the nodes' state printed showed the opposite: the topic existed on every node, its
partitions had leaders. What had not happened was the simulated admin client *hearing*
so. In eight seconds with fifteen crashes and eleven partitions the metadata group went
through thirteen terms; every answer to the admin's CreateTopics was lost or arrived
from a node that had just stopped being the controller; and the admin was written to
give up when the fault phase ended, with the producers still waiting for its word.

The broker was right and the test client was wrong, so the client was fixed (it keeps
asking until it is answered, as a real admin tool retries) and the message corrected.
The campaign was then run again in full; the numbers in the README are from that second
run, and this note is the record of the first.

**20. Making the read barrier's planted bug catchable took a new kind of fault.**
With the barrier removed, nothing failed: not in 1,500 simulator runs, not in any test.
The first attempt to close that gap was a better client: a "hunter" that reads a
committer's offset from every node in turn, and a committer that abandons a silent
coordinator after 150 ms instead of 800. Still nothing in 450 runs. Working through the
timeline explained why. A coordinator cut off from its peers steps down after two
election timeouts without an answer; its successor cannot even be elected before one
election timeout has passed, and then has to commit its marker and load the groups
before it acknowledges anything. The stale coordinator is gone before there is anything
newer than what it remembers. And a coordinator that was merely paused finds its
successor's messages at the head of its queue when it wakes, and steps down before it
reads the client's request. With clocks that work, check-quorum hides the bug the
barrier is there for.

So the fault that matters is a clock that cannot be trusted, which is precisely the
assumption a read barrier exists to avoid. The simulator now has one: a node's clock
stands still for a while (as a suspended virtual machine's does) while the node keeps
handling requests. In a profile built around it (`clocks-3`: frequent partitions, long
stalls) the planted bug is caught in about a fifth of the seeds (97 of 500, 19.4%, in the
committed `reports/sim.json`; while the fault was being built, a smaller run was noted here
as "about a quarter"), always by invariant 4 and always by the hunter: "node 2 answered a read with committed offset 41, but 46 was
acknowledged before the read was sent". The unmodified broker passes the same profile.

**21. Stalled clocks: nine failing seeds, six of them the simulator's fault and three the broker's.**
The first campaign with the new fault (entry 20) was not clean: 7 of 20,000 seeds in the
two profiles with clock stalls reported violations, with no bug planted. The rerun
after the fixes below found 2 more of the first kind, from a second way the simulator
could reorder a paused node's inbox (it would take a newer event from its queue in the
middle of handing over the older ones). Each rerun was a full one; the numbers in the
README are from the first campaign that was clean from start to finish.

Four (then six) were the simulator. A committed offset was read back as 35 after 36 had been
acknowledged, on one node, in one term. The log really did hold 36 before 35: the
simulator's slow-disk model re-queued each event that arrived during a pause at the end
of the pause, and two overlapping pauses could hand a node two requests in the opposite
order to their arrival, 200 ms apart. No real process does that to its inbox. A paused
node now has an ordered inbox. (Two of the six I traced event by event, down to the two
appends arriving at the coordinator in the wrong order; the other four stopped
reproducing with the ordering fixes alone.)

Three were the broker, and survive that fix. With its clock standing still a leader
never notices it has lost its quorum, so it goes on believing. A reader that had
consumed up to offset 125 from the new leader asked the old one and was told
`OFFSET_OUT_OF_RANGE`: true of the old leader's shorter log, false of the partition,
and a real consumer would have reset its position. Twice an idempotent producer was
told `OUT_OF_ORDER_SEQUENCE_NUMBER` by a leader that simply lacked its latest batches;
a real producer treats that as fatal. Both verdicts now wait for a quorum to confirm the
leadership, like OffsetFetch does, and answer `NOT_LEADER_OR_FOLLOWER` otherwise. The
nine seeds, with seed 6256 of entry 19, are kept as `TestSeedsThatOnceFailed`
(`internal/sim/debug_test.go`), each labelled with what it exposed. The broker's three are
clocks-3 seeds 9119 (`OFFSET_OUT_OF_RANGE`), 9300 and 9851 (`OUT_OF_ORDER_SEQUENCE_NUMBER`):
with the fix of `af00e5e` reverted in a scratch copy of that commit, exactly those three
fail again, with those errors, and the four simulator seeds of that commit do not
(checked on 2026-12-08).

The design document's list of limits used to say a stale leader's answers are "stale but never wrong". That was
written from the armchair. It took a fault that breaks the clock, and a checker that
judges what the client was told, to find the two answers for which it was false.

**22. The first "broker crash" of the benchmark work was the profiler.**
To find where the broker spends its time I added a CPU profile switched on by an
environment variable. The second profiling run, with `--fsync always`, ended with the
broker dead and Kafka's producer tool hanging: `fatal error: unexpected signal during
runtime execution`, an access violation. The trace is entirely inside the Go runtime's
own profiling thread (`runtime.profileLoop` -> `sigprof` -> `unwinder.initAt`), walking
the stack of a thread that was inside a file sync. No Heartwood frame is involved, the
same load without the profiler runs for as long as asked, and the profile with
`--fsync never` completes. So: Go 1.27.4's CPU profiler on Windows can crash the
process it profiles. The switch stays (it is off unless asked for, and it found what it
was for), with this note as its warning; profiles for this milestone were taken with
`--fsync never`.

**23. A matrix cell failed against real Kafka once in CI: the test was racing the broker.**
CI run 47466541841 failed on the Kafka leg, not on Heartwood: `kafka sarama
produce-acks-0 fail 30.2s 500 of 500 produced records are missing from the log`. The
same commit had passed that cell an hour earlier. A cell that fails against the oracle
is a flaw in the test, so the matrix said `invalid_fails_on_kafka: 1`, as it should.

The cell created a topic and at once started a client that produces with `acks=0`. A
successful CreateTopics does not mean the broker will accept a produce yet. Kafka 4.4.0's
`BrokerMetadataPublisher.onMetadataUpdate` first publishes the new metadata image
(`metadataCache.setImage`, line 130) and only then creates the partitions
(`replicaManager.applyDelta`, line 148). In between, a Metadata request already lists
the topic with a leader, and a produce is refused with a retriable error. Every client
retries that, except one that asked for no answer: for `acks=0` `KafkaApis` (lines 512
to 525) logs "Closing connection due to error during produce request ... with ack=0"
and closes the connection, and everything the client sent is gone, silently. The two Go
clients start in milliseconds, which is how one of them landed in the window on a
two-core runner.

What I could not do is reproduce it here: 240 topics created and produced to at once
with `acks=0` (150 of them with the Sarama driver itself, 30 with Kafka's data on the
slow system disk) lost nothing on this laptop. So the cause is established from Kafka's
source and the shape of the failure (all 500 records, one fast client, one run in many),
not from a reproduction, and I am saying so.

The fix does not sleep. After creating a topic the harness now waits until every
partition answers an offset lookup without error, which is answered by the same part of
the broker that accepts a produce (`waitWritable`). It applies to every cell that
creates a topic through the harness, which covers all six `acks=0` cells; the other
cells' clients were never at risk, because they get an answer and retry. And so that a
recurrence would name its own cause, a cell that fails on the Kafka leg now carries
what Kafka's log said while it ran. The experiment is kept as a skipped test
(`matrix/runner/acks0_experiment_test.go`).

After the change the six `acks=0` cells were run against real Kafka eight times in a
row: 48 of 48 passed. That shows the wait does no harm; since the failure never
occurred on this machine before the change either, it does not show the race is gone.
Only CI runs over time can, and the log evidence is there for the day one does not.
Since the change the cell has passed against Kafka in three Linux CI runs out of three
(47563567289, 47565453524 and 47567416770, all at commit 62e33e3). That is three runs,
not a proof. (Later: as of run 48057278539 on 2026-12-08, the six `acks=0` cells had
passed against Kafka in all twelve CI runs since the change, per each run's
`matrix-report` artifact; still not a proof.)

**24. The benchmark was polite to its own numbers and rude to everyone else.**
The first head-to-head session that ran while the laptop was busy (95% CPU load from
other work) recorded a sixth of its neighbours' throughput, so the harness was taught
to sample the load for 30 seconds before every session and to wait for a quiet machine
by a fixed rule. It waited inside the lock that serialises timing-sensitive work on the
laptop. On a machine that was rarely quiet that meant the five-run series held the lock
almost without a break for two hours, most of it spent waiting, and another builder's
benchmark could not start. Nothing was wrong with the numbers and everything with the
manners. `scripts/bench.sh` now takes the benchmark in slices of at most 25 minutes
with a rest between them, does all its waiting outside the lock, and the harness
resumes from the sessions already in its report (`-bench-budget-minutes`,
`-bench-resume`). The committed `reports/bench.json` was made before that, in one
piece; nine of its fifteen sessions started above the 15% load bar, and the README
prints each session beside its load rather than hiding that in a median.

## Milestone 5 in CI

**25. A broker in the three-broker step died at start-up three times, and why is still unknown.**
The `matrix` job's three-broker step failed in three CI runs in a row: run 47573844850 at
`ee3399a`, then run 47996516515 at `dcd4420`, attempts 1 and 2. Each time a cluster's
node 2 exited before opening its port: Kafka's node 2 in all three, and in attempt 1 of
the second run Heartwood's node 2 as well. All the job printed was "process exited
during start-up: exit status 1" and the path of a run directory that the runner then
deleted and CI never uploaded. So the one piece of evidence that mattered, the dead
broker's own log, was thrown away, three times.

Two changes followed. The first was to make the next failure readable: `22c8f29` makes
a start-up failure quote the tail of each log the broker wrote (and its error lines,
`bfe2f9e`), probe every port before a start and report a busy one by address, and keep
the run directory, which the job now uploads when it fails. The second was a guess:
the runner's fixed ports (39092 to 39611) sat inside Linux's ephemeral range (32768 to
60999), where the kernel may hand the same port to an outgoing connection, and a broker
that then binds it exits. Only node 2's ports were even, and Linux tries even ports
first for `connect()`. That fits the pattern; it was never confirmed. `c49fc1c` moved
every fixed port to 29xxx, and `ports_test.go` fails if one returns to the range.

Since then the step has passed three times: run 48003645539 at `22c8f29` (diagnostics,
but still the old ports), and runs 48006616289 and 48009512786 at `420a2a7` (new ports).
The pass on the old ports is the awkward part: it means the failure was intermittent
before the move too, so three green runs cannot show the move fixed anything. The root
cause is unconfirmed. What has changed is that a recurrence will now name its own
cause in the job's output. (Later: as of run 48057278539 on 2026-12-08, the step had also
passed in 48014953942, 48053726547 and 48057278539; in 48049307889 it did not run, because
the step before it failed, entry 27.)

**26. The rolling restart on Kubernetes passed while producers waited 73 seconds.**
The `kubernetes` job (`scripts/ci-k8s-rolling.sh`) replaces the three pods of the
StatefulSet on a single-node kind cluster, one at a time and each only after the
previous one passes `/readyz`, while `hw-smoke rolling` (`matrix/smoke/main.go`)
produces at 100 records/s with `acks=all` and consumes in a group. It passes when every
acknowledged record is in the log exactly once. (This entry was written after the job's
first four runs; every later run is listed in the README's footnote 25.) It had run four
times and passed four times, 0 lost and 0 duplicates each time (`reports/kubernetes-rolling-ci*.json`). In
its first run (47996516515 at `dcd4420`) the acknowledgements per 10 seconds were
`[999, 999, 834, 0, 0, 0, 0, 0, 0, 0, 7770]`, and `longest_gap_between_acks_ms` was
73,211 (`reports/kubernetes-rolling-ci-47996516515.json`).

Was that the brokers or the way the client counts? The client sends on a ticker with
asynchronous `Produce` calls and stamps each record when its acknowledgement callback
runs, so a gap in the buckets is a gap in acknowledgements, not in sending:
`records_sent` is 10,602, about 106 s of ticks, so it kept sending through the gap, and
the 7,770 in the last bucket is the backlog being acknowledged once things moved again.
Two observations say the brokers were the ones stalled. First, the client's own watch
loop only stops once every broker answers `/readyz`; its `produce_seconds` was 107 where
the other runs' were 53 to 60, while `/metrics` answered throughout (`polls_unreachable`
is 1 per broker). Second, and independent of the client, Kubernetes said so: in the
job's log (job 147248580782), `kubectl rollout status` printed "Waiting for 3 pods to be
ready..." at 05:46:41, as the third pod was being replaced (the client's last
acknowledgement before the gap came a second or two before that pod's new process
started), and "Waiting for 2 pods" only at 05:47:50. For about 70 s no pod passed
`/readyz`. Which of its reasons applied (a group with no known leader, a failed group, a
leader that had not committed its first entry, or a snapshot that timed out) was not
recorded. In the three later runs the longest gaps were 37,
50 and 1,812 ms and `rollout status` never waited for more than one pod.

What could not be concluded at the time: why. The pods' logs were only printed when the
job failed, and this run passed. The broker code is the same in all four runs (`git diff
dcd4420 420a2a7` is empty for `internal`, `cmd`, `deploy`, `Dockerfile` and
`matrix/smoke`), so it was not a code change. The third pod followed the second about 4 s
later both in the stalled run and in run 48009512786 (longest gap 1,812 ms), against about
11 and 12 s in the other two, so the pace was not the whole story. Two hypotheses were
written down untested: the cluster DNS answering with a replaced pod's old IP, and a peer
link (`internal/server/peers.go`, `peerSend`) noticing a dead connection only when a write
to it fails. What follows found the second at work in nearly every run, ruled out the
first, and fixed it; how far that explains the 73 s itself is said at the end.

*Making the run explain itself* (`99a2d9e`, no change in behaviour). The brokers log every
peer link that comes up (with the IP the name resolved to) and goes down (with the error,
the bytes written and the time since the last good write). `hw-smoke rolling` prints, every
second, each broker's `/readyz` reason and what the cluster DNS answers for its name. The
CI script keeps every pod's log whether the job passes or not (streamed, since a replaced
pod's log is deleted with it), and once a second reads the peer-port sockets of every
broker from inside its pod's network namespace with `ss`. A manual workflow,
`k8s-stall.yml`, repeats the rolling restart on a fresh StatefulSet N times in one job.
(`workflow_dispatch` only works for a file on the default branch, so the runs were
started by a push trigger that exists only on a scratch branch.)

*What the unfixed build showed* (run 48017438462, 7 repetitions,
`reports/kubernetes-stall-before-48017438462.json`): none went over the bound (longest
gaps 0.1 to 5.0 s), but in 6 of the 7 a node kept an outgoing link 8 to 34 s after the
far end had closed it (`evidence.reps_with_a_link_kept_over_1s_after_its_peer_closed`,
`evidence.reps[*].stale_links`). Repetition 1 shows the whole sequence (UTC):
heartwood-1 (node 2) exits at 08:15:41.876; at 42.015 node 3's link to its old IP
10.244.0.10 is in CLOSE-WAIT, so the FIN arrived and nothing read it; from 44 s the
socket's Send-Q climbs to 82,514 bytes (`evidence.reps[0].stale_links[0].max_send_q`) while the retransmission timer backs off: nothing
acknowledged, nothing refused, the old IP is a black hole once the pod's network
namespace is gone; at 57.102 a write has blocked for 5 s and the link goes down with
`i/o timeout`; 0.2 s later node 3 resolves the name again and connects to the new pod at
10.244.0.13 at once. Every other kept link ended the same way, with 69 to 106 KB unsent.
A second run of the unfixed build (48019640942, 8 repetitions,
`reports/kubernetes-stall-before-48019640942.json`) kept such a link in all 8, for 8 to
67 s, and its rollout waited up to 68 s for a replaced pod to be ready
(`evidence.reps[*].seconds_between_replacements`, `evidence.longest_seconds_between_replacements`).
DNS was ruled out: the client saw "no such host" while no pod existed and the new IP
within about a second of the pod running, and kind's CoreDNS does not cache
`cluster.local` answers (the captured Corefile: `cache 30 { disable success cluster.local;
disable denial cluster.local }`).

Why repetition 1 did not stall, and how run 47996516515 did. In repetition 1 node 3 had
just won three groups when node 2 left, so it wrote heartbeats into the dead link ten
times a second and filled the buffer in 13 s; meanwhile the new node 2 was not ready
(`__consumer_offsets-1 has no known leader`: its leader was node 3, which could not reach
it), so the rollout waited until the link had been replaced. When the node holding the dead
link leads nothing, nothing depends on that link: the new node hears from the leader and is
ready in seconds, the rollout takes the third pod, and of the two survivors one cannot
reach the other, so no pre-vote completes. The dead link then fills only with votes, a few
hundred bytes a second, and lasts about a minute. That is the stalled run's shape: the
third pod 4 s after the second, every pod unready, 70 s. This last step is inferred: the
stalled run kept no logs, and the instrumented unfixed build did not stall in 15
repetitions (runs 48017438462 and 48019640942).

*Reproduced on the laptop.* `TestRollingRestartWhenReplacedPeersVanish`
(`internal/server/peers_test.go`) replays the rollout with three in-process brokers and a
TCP proxy on every link; stopping a node makes its links vanish like a deleted pod's IP:
a FIN, resets for 300 ms, then silence ("pod-deleted"), or silence alone. After each stop
the other two must elect and acknowledge a record, after each start all three must be
ready, each within 8 s (40 election timeouts of the test cluster). Against the old
transport the "silence" case failed 5 of 5 runs and "pod-deleted" 4 of 8: three times at
the third stop, the two survivors never electing, and once at the second. (The message of
`38fbe41` says "always" at the third stop; one of the four was not.) Two unit tests fail
10 of 10 on the old code: an idle link must redial when its peer closes it, and when its
peer goes silent.

*The fix* (`38fbe41`, `peers.go` only; the core and the simulator are untouched and their
golden hashes unchanged). The receiver pings the sender with one byte every quarter of an
election timeout (`pingPeer`), and the sender reads its link (`watchLink`): a close or reset
ends the link at once, and, from a peer that has pinged, one election timeout of silence
does; then it redials without waiting for something to send. A node of the previous
version neither pings nor reads, and keeps working with a new one (DESIGN 10). With the
fix the laptop test passed 13 of 13 runs.

*After* (run 48020001555, the fixed build `38fbe41`, 8 repetitions,
`reports/kubernetes-stall-after-48020001555.json`): no link was kept past its peer's
close (`evidence.reps_with_a_link_kept_over_1s_after_its_peer_closed` 0, against 14 of
15 before), no record lost or duplicated, and the rollout no longer waits on a dead link:
every pod was deleted 3.7 to 4.7 s after the one before
(`evidence.reps[*].seconds_between_replacements`; before, 10 of 30 such steps took 10 s
or more, up to 68.3 s). One number got worse: the longest gap was 10.2 s (repetition 1;
the others 0.1 to 6.5 s), against 5.3 s before. Its `broker_events_around_gap`:
heartwood-1, which led all three `hw-rolling` partitions, exited at 08:32:23.84, and
node 3 had won all three by 25.43; heartwood-0 was replaced at 27.83
(`replacements_in_gap` 2) but led none of them, and no `hw-rolling` election follows. So
it was one leader loss, and a client that stayed stuck 8.7 s after every partition had a
leader. Why, is inferred: the last moment DNS still gave heartwood-1's old address was
24.008, 10.07 s before acks resumed at 34.08, and franz-go v1.22.3 gives up a dial after
10 s (`dialTimeout: 10 * time.Second` in its `pkg/kgo/config.go`; hw-smoke keeps the
default); node 3's own dial to that address at about 24.05 failed with `i/o timeout`, so
the address was a black hole by then. The client logs no dials, so this is a match of
timings, not an observation. Nothing in it depends on the fix: the unfixed build is as
exposed to a client dial into a dead address, and 1 of 16 fixed repetitions against 0 of
15 unfixed says little either way. (The message of `b1ebefc` calls this gap two leader
losses; it was one.) No link went down for lack of pings (`no ping from the peer` appears
in none of the logs), so the new idle limit did not cause it.

A second run of the fixed build, made after the bound below was set (run 48045460715,
8 repetitions, `reports/kubernetes-stall-after-48045460715.json`, broker unchanged since
`38fbe41`): 0 links kept, 0 lost, 0 duplicates, longest gaps 1.3 to 4.2 s, each holding
one replacement (`replacements_in_gap` 1). One step took 16.8 s; its pod sat 8 s in
Pending and 13.7 s passed before its container ran (`pods-watch.txt`), and it was ready
1.7 s after that, so that wait was Kubernetes starting a container, not the broker.
Over both runs: 16 repetitions, 0 over the bound, longest gap 10.2 s.

*The bound.* The client now fails a run whose longest gap between acknowledgements,
counted to the end of producing, exceeds `-max-gap`; the Job sets 20 s. One leader loss
costs the client at most about 11 s: up to 2 s before a follower stands (the election
timeout is drawn between 1 and 2 s), up to 2 s more for one split vote, up to 1 s for a
link to a replaced peer to be noticed and redialled, and up to 5 s before franz-go
refreshes metadata (`MetadataMinAge`) plus about 1 s of retry backoff; a 10 s dial into a
dead address fits inside that (repetition 1 above, 10.2 s, used nearly all of it). Most
rollout steps take about 4 s, before the fix and after it, so the next replacement can
come before the client is back; if that pod leads the partitions too, a second loss lands
in the same gap and adds the time between the two: at most 4.7 s in 31 of the 32 steps
seen after the fix, so 15.7 s, and 20 s leaves a quarter on top for a 2-CPU runner. That
chain is derived, not observed; a step longer than the client's recovery cannot chain at
all. (The first version of this bound, 15 s, budgeted one loss, which a 10 s dial leaves
almost no room in.) A pod's restart time is deliberately not in it: the readiness gate is
there so that two nodes serve throughout, and a gap that contains a restart is the failure
the bound is meant to catch. What it does not cover: a step between about 5 and 11 s that
still lands inside the first loss's gap (up to about 22 s in theory), and a third loss in
the same gap, which needs every partition to have moved twice onto the next pod to be
replaced (about 20.4 s). Neither has happened in the 16 repetitions so far. That the
check fails a run was tried on the laptop only: `scripts/rolling-local.sh` with
`-max-gap=200ms` added exits 1 with "no record was acknowledged for 4358 ms, longer than
the bound of 200 ms"; no CI run has gone over 20 s.

What remains open: the 73 s stall itself was never reproduced on Kubernetes, before or
after (0 of 15 unfixed repetitions went over 20 s, nor over 15 s), so its last step rests
on the mechanism observed in the other runs and on the laptop test; the Kubernetes
bound is a tripwire for that shape, and the laptop test is what fails without the fix.
The readiness gate still does not check that every peer can reach a restarted node;
with the fix a link to it is replaced within about a second, which makes that window
small, not empty.

**27. The version sweep failed against real Kafka once in CI, again because the harness raced the broker.**
CI run 48049307889 (commit e0cdf09) failed on the Kafka leg, with Heartwood clean: `kafka
(version sweep) CreateTopics v6 fail independent reader sees -1 partitions (<nil>)`, so
83 of 84 pairs. -1 with no error is how `ref.partitions` reports a topic that Metadata
says does not exist. The sweep step had franz-go create a 2-partition topic at
CreateTopics v6 and then, a single time, asked the harness's own reader for it.

Like entry 23, a success from CreateTopics promises less than the test assumed. Kafka
4.4.0's broker forwards CreateTopics to the controller (`KafkaApis.scala`, line 190), and
`QuorumController` answers once the record is committed to the metadata log (the write
event waits in `deferredEventQueue`, lines 862 and 1000). The broker's metadata cache is
fed by a separate listener that applies the same record a moment later, and a Metadata
request in between is told the topic does not exist. This one did reproduce on the
laptop, though only after the fix: in the first of two sweeps against Kafka with it,
the reader saw `hw-sweep-...-CreateTopics-v5` only on its second poll, one 100 ms wait
after the first; the old single read would have failed there. That is 1 of 10 creations
on the laptop. In CI it was 1 failure in the 15 `ci` runs whose logs show a Kafka-leg
sweep result (the two others are 46766076666, whose CI did not run the sweep yet, and
47573080112, cancelled before its Kafka-leg sweep finished). Each of the 15 created five topics
this way (CreateTopics v3 to v7, the range Heartwood advertises), so 1 in 75 creations.
Kafka's own log from the CI run was not examined, so that failure is matched to this
cause by its shape, not observed directly.

The fix makes the reader wait for the topic, with a bound, and nothing else.
`ref.waitCreated` polls every 100 ms while the topic is absent, for at most 15 s
(`createdVisibleWithin`), and fails with "still does not see the topic" if it never
appears. The bound is the same for both legs, so Heartwood is not given more room than
Kafka. Only absence is retried: a topic visible with the wrong partition count, or a
read that errors, fails on the spot, so the wait cannot turn a broker that creates the
wrong topic into a pass. A wait that took more than one poll is printed, so CI logs
will show how often Kafka needs it. `TestCreatedTopicCheck` (`matrix/runner/created_test.go`)
is the checker's negative control: a topic that never appears fails after the bound, a
wrong count fails on the poll that sees it, and a failing read or a cancelled context
fails too. Planting either bug in `pollCreated` (a pass at the deadline, or a retry on a
wrong count) makes that test fail.

The same single read was in the matrix's `topic-create` cell (`cells.go`), which
checks a topic each client created, and it now uses the same wait. It never failed in
CI, probably because the client's second create (which must fail with
TOPIC_ALREADY_EXISTS) gives the broker time to catch up first. The other sweep steps and
cells either create topics through `ref.createTopic`, which already waits until the
topic is writable (entry 23), or already poll (the DeleteTopics step and `topic-delete`
cell). The benchmark and the `kafka-dump-log` check create topics and then produce with
clients that retry an unknown topic, so they do not have this race.

**28. Refreshing the evidence after the peer-link fix: one client crash, and what it was.**
An independent audit of `e0cdf09` re-ran everything it could from a fresh clone and
reproduced it, but pointed out that the reports of real processes (the client matrix,
the failover cells and the hard-kill test, the local rolling restart, the quickstart,
and every CI report) had all been made before `38fbe41` changed the peer transport. They
were made again at `7f23655`: the CI reports by workflow run 48057278539 (every job
green), and the laptop ones from a fresh clone of that commit, with the options the
earlier reports record. The benchmark was not re-run: the laptop was busy, and a single
node never opens a peer link (the README says what else changed since it was measured).
The core, codec, storage and simulator reports were not re-run either; none of them runs
`internal/server/peers.go`.

The Kafka leg of the matrix passed every cell. The Heartwood leg failed one:
`heartwood kafka-python fetch-latest fail 6.1s driver failed (exit status 0xc0000409)`.
The driver's last output was a traceback ending in kafka-python's own
`kafka/cluster.py`, line 103, `close`, at `self._wakeup.notify()`, with Windows'
"An operation was attempted on something that is not a socket", followed by
`Fatal Python error: _enter_buffered_busy: could not acquire lock for <_io.BufferedWriter
name='<stderr>'> at interpreter shutdown, possibly due to daemon threads`. 0xc0000409 is
the status of a process that aborted itself. So the client process died while closing,
inside the library's wakeup socket and the interpreter's shutdown, and the harness
counts a driver that does not exit cleanly as a failed cell; whether the records had
been read before the crash is not recorded.

To see whether the broker had a part in it, the same cell was run on its own, against
the same build on the same laptop, into a scratch report that was not committed: 20 of
20 passed against Heartwood and 10 of 10 against Kafka. Counting the two full legs as
well, that cell failed once in 22 runs against Heartwood at this commit and never in 11
against Kafka. The crash was in the client's own teardown (interpreter shutdown, and the
socket by which the client wakes its own event loop, not one to a broker), so it is
classed as the client's; that is an inference, not a reproduction. The whole Heartwood
leg was then run again, every one of its 99 cells passed, and that second run is what
`reports/matrix.json` holds; the README's footnote 1 says the leg was run twice.
Nothing in the harness was changed to make the cell pass.

The three-process run (`scripts/cluster.sh`, 30 hard kills as before) passed: 30 kills,
43,958 records acknowledged, 0 lost, 0 duplicates, and the six failover cells passed
(`reports/matrix.json`, `legs.heartwood.extras.chaos`; it was 43,954 at the earlier
commit). The rehearsed rolling restart (`scripts/rolling-local.sh`) passed: 2,821
acknowledged, 0 lost, 0 duplicates, longest gap between acknowledgements 923 ms
(`reports/rolling-local.json`; earlier 2,509 and 3,916 ms).

The quickstart from the clean clone failed on its first attempt, three seconds in, at its
first Kafka command: `kafka-topics.bat` stopped with "The input line is too long", the
limit of Windows' command interpreter, which Kafka's launcher reaches when it builds a
class path from 110 jar files under a long directory. Run on its own, the launcher fails
the same way from `$HEARTWOOD_DATA/kafka_2.13-4.4.0` and works from a copy of the same
Kafka 4.4.0 at a path seven characters shorter. `scripts/quickstart.sh` has
`QUICKSTART_KAFKA_HOME` for exactly this; with it set to the shorter copy, all 14
commands succeeded in 24 s (`reports/quickstart.json`; earlier 39 s at `2d4252c`). No
Heartwood command was involved in the failure, and on Linux in CI the commands run as
written (`reports/quickstart-ci.json`).
