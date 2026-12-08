# Resume bullets

For a resume entry titled something like **Heartwood: Kafka-compatible message broker
(Go)**. Four primary bullets, then four alternates that can replace any of them. Every
number has a footnote naming the report key (or test) it comes from and the conditions
it was measured under; check the footnote before changing a figure. The bold phrases are
the entry's vital metrics: at most three per project, so when an alternate replaces a
primary bullet, keep three bold phrases across the four.

## Primary

1. Built a Kafka-compatible broker in Go on a deterministic core, plus a simulator that
   replays whole Raft clusters from a seed: **40,000 seeds** of crashes and
   partitions found 0 violations, yet a planted ack bug was caught in 90%.[^sim]

2. Implemented the Kafka wire protocol with a code generator over Apache's message
   definitions; **105 of 108** operation cells pass for 6 unmodified clients in Java, Go,
   Python and JS, each first checked against real Kafka.[^matrix]

3. Benchmarked against Apache Kafka on one node and one partition, page-cache durability
   on both: **1.77x** its producer throughput, start-up in 29 ms vs 3.8 s and 8 vs 346 MiB
   idle memory; with an fsync per batch, Heartwood is slower.[^bench]

4. Added a stalled-clock fault to the simulator when a planted read-barrier bug went
   unseen; it then caught that bug in 97 of 500 seeds and exposed 3 stale-leader errors,
   fixed by confirming leadership with a quorum before answering.[^clocks]

## Alternates

5. Wrote a crash-safe log engine in Kafka's on-disk format, tested on a simulated disk
   that tears unsynced writes: 60,000 damage-and-recover trials kept all **1,358,020**
   synced batches, and Kafka's own dump tool validates the files.[^storage]

6. Traced the fsync-per-batch slowdown to the server serialising each producer's requests
   and let consecutive produces share one fsync, keeping Kafka's ordering: 33,700 to
   76,640 records/s (**2.27x**) at fsync=always.[^pipelining]

7. Hardened failover with hard-kill tests of 3 local broker processes: 30 kills under an
   idempotent producer lost **0 of 43,954** acknowledged records with no duplicates, and
   a /readyz-gated rolling restart lost none of 2,509.[^chaos]

8. Compiled the cluster simulator to WebAssembly with a JavaScript API for scripting
   crashes, partitions and clock stalls in the browser; replaying native runs under Node
   matched **9 of 9** call by call, at 1.8 MB gzipped.[^wasm]

## What these bullets must not be stretched into

- **Not "faster than Kafka".** The 1.77x is one node, one partition, one producer, on a
  shared Windows laptop, with Kafka's heap capped at 512 MiB, and only with Heartwood's
  fsync switched off to match Kafka's default page-cache durability. With Heartwood's own
  default (an fsync before every acknowledgement) it produced 73,828 records/s against
  Kafka's 98,697. The consumer figures were a tie. No multi-node comparison was run.
- **Not Kubernetes or Docker experience shown in practice.** The Dockerfile, compose
  file, Kubernetes manifests and their CI jobs are written but have never run. The
  rolling restart in bullet 7 was three local processes on the laptop.
- **Not "found by the simulator" for everything.** Two real replication bugs were found
  by reading the code after 9,000 clean seeds (`docs/BUILD_NOTES.md`, entry 18), and two
  planted bugs are rarely or never caught (`reports/sim.json`, `planted_bugs`).
- Built by directing AI coding agents (Claude, through Claude Code), as the README says;
  be ready to explain any line (`docs/INTERVIEW_NOTES.md`).

[^sim]: `reports/sim.json`: `campaign.total.seeds` (40,000), `campaign.total.seeds_with_invariant_violations` (0) and `campaign.total.seeds_not_converged_after_healing` (0), over four profiles (`campaign.profiles`; faults also include message loss, duplication, slow disks and stalled clocks); `planted_bugs.bugs[0]`, `ack-before-quorum`: `seeds_where_an_invariant_fired` 1,795 of `seeds` 2,000 (89.8%). Simulated time and disks, on the development laptop. Determinism of the replay: `determinism` (400 pairs, 0 differing).
[^matrix]: `reports/matrix.json`: `summary.total` 108, `summary.applicable` 105, `summary.passed` 93 plus `summary.passed_kafka_leg_proven_in_linux_ci` 12, `summary.failed` 0, `summary.not_applicable` 3. Apache Kafka 4.4.0 is the oracle; the 12 cells' Kafka legs ran in Linux CI (`reports/matrix-ci.json`, run 47417676368) because Kafka cannot delete topics on Windows. The codec is generated from the 203 definition files in `protocol/definitions/` (`THIRD_PARTY.md`).
[^bench]: `reports/bench.json`, medians of 5 interleaved runs of 1,000,000 records of 1 KiB with Kafka's own perf tools, `acks=1`: `results.heartwood.stats.produce_acks1_records_per_sec.median` 174,795 (Heartwood `--fsync never`) / `results.kafka.stats.produce_acks1_records_per_sec.median` 98,697 = 1.77; `startup_ms.median` 29 vs 3,803; `idle_rss_mib.median` 7.6 vs 345.7. With `--fsync always`, `results.heartwood_fsync.stats.produce_acks1_records_per_sec.median` 73,828. One shared Windows laptop (`meta`), 9 of 15 sessions started above the 15% CPU-load bar (`sessions[*].cpu_load_percent_30s_before`), Kafka broker heap `-Xms256m -Xmx512m` with default flush settings (`results.kafka.configuration`).
[^clocks]: `reports/sim.json`: `planted_bugs.bugs[6]` (`no-read-barrier`), `by_profile` entry `clocks-3`: `seeds_where_an_invariant_fired` 97 of `seeds` 500. The three broker errors are seeds kept as `TestSeedsThatOnceFailed` (`internal/sim/debug_test.go`), with the story in `docs/BUILD_NOTES.md`, entries 20 and 21.
[^storage]: `reports/storage-recovery.json`: `simulated_disk.trials` 60,000, `simulated_disk.batches_synced` 1,358,020, `simulated_disk.violations` 0; `real_files` for the same checks on real files. Kafka's `kafka-dump-log`: `reports/matrix.json`, `legs.heartwood.extras.kafka-dump-log`.
[^pipelining]: `reports/optimisation-pipelining.json`, medians of 5 interleaved runs of 500,000 records, `acks=1`, `--fsync always`: `results.before_fsync.stats.produce_acks1_records_per_sec.median` 33,700 -> `results.heartwood_fsync.stats.produce_acks1_records_per_sec.median` 76,640. Same laptop, same caveats as the head-to-head. The change is `Server.pump` (`internal/server/server.go`).
[^chaos]: `reports/matrix.json`, `legs.heartwood.extras.chaos`: `kills` 30, `records_acknowledged` 43,954, `acknowledged_records_lost` 0, `duplicates` 0; franz-go with `acks=all`, idempotent, consuming in a group, three processes on the laptop. Rolling restart: `reports/rolling-local.json`, `rolling.facts.records_acknowledged` 2,509, `rolling.facts.acknowledged_records_lost` 0 (`scripts/rolling-local.sh`; local processes, not Kubernetes).
[^wasm]: `reports/wasm.json`: `native_vs_wasm.runs_same` 9, `native_vs_wasm.runs_different` 0, `wasm_gzip_bytes` 1,813,121. Run under Node on the development laptop (`scripts/wasm.sh`); the `wasm` CI job has not run yet.
