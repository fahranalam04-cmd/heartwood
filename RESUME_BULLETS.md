# Resume bullets

For a resume entry titled something like **Heartwood: message broker speaking Kafka's wire
protocol (Go)**. The project was built by directing AI coding agents (Anthropic's Claude,
through Claude Code), not by typing the code; the bullets say what the project does and
measured, and the owner should be ready to explain any of it from `docs/INTERVIEW_NOTES.md`.
Four primary bullets, then four alternates that can replace any of them. Each bullet marks
one to three vital metrics in bold. Every number has a footnote naming the report key it
comes from (as `reports/<file>.json:<key>`, with `= value` where a value is claimed) and
the conditions it was measured under; `scripts/check-doc-numbers.py`, run by
`scripts/test.sh`, fails if a cited key is missing, a cited value differs from the report,
or a number in a bullet is not in its footnote.

## Primary

1. Built a Go broker that speaks Kafka's wire protocol on a deterministic core, plus a
   simulator that reproduces Raft clusters from a seed: **40,000 seeds** of crashes and
   partitions found 0 violations, yet a planted ack bug was flagged in **90%**.[^sim]

2. Generated the wire codec from all 203 Apache Kafka message definitions and served 22
   APIs (produce, fetch, groups, topic admin); **105 of 108** cells pass for 6 unmodified
   clients, each first checked against real Kafka.[^matrix]

3. Benchmarked against Apache Kafka on one node and one partition, page-cache durability
   on both: **1.77x** its producer throughput, start-up in 29 ms vs 3.8 s and 8 vs 346 MiB
   idle memory; with an fsync per batch, Heartwood is slower.[^bench]

4. Added a stalled-clock fault to the simulator after a planted read-barrier bug went
   unseen; it then exposed that bug in **97 of 500** seeds and **3 stale-leader errors** in
   the broker, fixed by waiting for a quorum to confirm leadership.[^clocks]

## Alternates

5. Designed a crash-safe log engine in Kafka's on-disk format, exercised on a simulated
   disk that tears unsynced writes: 60,000 damage-and-recover trials recovered all
   **1,358,020** synced batches; Kafka's dump tool validates the files.[^storage]

6. Diagnosed the fsync-per-batch slowdown as the server serialising each producer's
   requests and let consecutive produces share one fsync, preserving Kafka's ordering:
   33,700 to 76,640 records/s (**2.27x**) at fsync=always.[^pipelining]

7. Hardened failover with hard-kill tests: 30 kills of 3 local brokers under an idempotent
   producer lost **0 of 43,958** acknowledged records, as did a /readyz-gated rolling
   restart of a 3-pod StatefulSet on kind in CI (0 of 5,315).[^chaos]

8. Compiled the cluster simulator to WebAssembly for a live browser demo of crashes,
   partitions and clock stalls; native runs replayed under Node matched **9 of 9** call by
   call, and so did 6 of 6 runs driven through headless Chromium.[^wasm]

## What these bullets must not be stretched into

- **Not "Kafka-compatible" without the scope.** The codec covers all 203 message
  definitions; the broker serves 22 API keys (`protocol/SUPPORTED.md`): produce, fetch,
  classic consumer groups and topic administration. No transactions, no fetch sessions,
  no newer consumer-group protocol.
- **Not "faster than Kafka".** The 1.77x is one node, one partition, one producer, on a
  shared Windows laptop, with Kafka's heap capped at 512 MiB, and only with Heartwood's
  fsync switched off to match Kafka's default page-cache durability. With Heartwood's own
  default (an fsync before every acknowledgement) it produced 73,828 records/s against
  Kafka's 98,697. The consumer figures were a tie. No multi-node comparison was run. It was
  measured at commit `4c1aaf0` and not re-measured after later changes.
- **Not production Kubernetes, and not zero downtime.** The image (13.0 MB, non-root),
  the compose cluster and the rolling restart in bullet 7 ran only in GitHub Actions,
  Kubernetes as a single-node kind cluster on one 2-CPU runner, restarting the same
  image. In the job's first run no record was acknowledged for 73 s; none was lost. The
  cause (peer links kept open to a replaced pod's vanished IP) was traced and fixed, but
  that stall itself was never reproduced on Kubernetes (`docs/BUILD_NOTES.md`, entry 26).
  Fair to say: the project ships a Dockerfile, a compose file and StatefulSet manifests,
  each exercised in CI.[^k8s]
- **Not "found by the simulator" for everything.** Two real replication bugs were found
  by reading the code after 9,000 clean seeds (`docs/BUILD_NOTES.md`, entry 18), and two
  planted bugs are rarely or never caught (`reports/sim.json`, `planted_bugs`).

[^sim]: Simulated time and disks, on the development laptop, at commit `a1444f0`: `reports/sim.json:campaign.total.seeds` = 40,000, `reports/sim.json:campaign.total.seeds_with_invariant_violations` = 0, `reports/sim.json:campaign.total.seeds_not_converged_after_healing` = 0, over four profiles (`reports/sim.json:campaign.profiles`; faults also include message loss, duplication, slow disks and stalled clocks). The planted bug is `reports/sim.json:planted_bugs.bugs[0].planted_bug` (`ack-before-quorum`): `reports/sim.json:planted_bugs.bugs[0].seeds_where_an_invariant_fired` = 1,795 of `reports/sim.json:planted_bugs.bugs[0].seeds` = 2,000, 89.8%, which the bullet rounds to 90%. Replay is checked by `reports/sim.json:determinism.pairs_with_differing_runs` = 0.
[^matrix]: `reports/matrix.json:summary.total` = 108, `reports/matrix.json:summary.applicable` = 105, `reports/matrix.json:summary.passed` = 93 plus `reports/matrix.json:summary.passed_kafka_leg_proven_in_linux_ci` = 12 (105 of 108), `reports/matrix.json:summary.failed` = 0, `reports/matrix.json:summary.not_applicable` = 3; 6 clients, the client ids in `reports/matrix.json:cells`. Apache Kafka 4.4.0 is the oracle; the 12 cells' Kafka legs ran in Linux CI (`reports/matrix.json:linux_ci_evidence.kafka.ci_run`) because Kafka cannot delete topics on Windows and the laptop did not run three Kafka JVMs. The codec is generated from the 203 definition files in `protocol/definitions/` (`THIRD_PARTY.md`); the broker serves 22 API keys, listed in `protocol/SUPPORTED.md` and in `reports/protocol.json:served_apis[21]` (the 22nd and last).
[^bench]: Measured at commit `4c1aaf0` on one shared Windows laptop and not re-measured since; medians of 5 interleaved runs of 1,000,000 records of 1 KiB with Kafka's own perf tools, `acks=1`: `reports/bench.json:results.heartwood.stats.produce_acks1_records_per_sec.median` = 174,795 (Heartwood `--fsync never`) over `reports/bench.json:results.kafka.stats.produce_acks1_records_per_sec.median` = 98,697 is 1.77; `reports/bench.json:results.heartwood.stats.startup_ms.median` = 29 against `reports/bench.json:results.kafka.stats.startup_ms.median` = 3,803 (3.8 s); `reports/bench.json:results.heartwood.stats.idle_rss_mib.median` = 7.6 (8) against `reports/bench.json:results.kafka.stats.idle_rss_mib.median` = 345.7 (346). With `--fsync always`, `reports/bench.json:results.heartwood_fsync.stats.produce_acks1_records_per_sec.median` = 73,828. 9 of 15 sessions started above the 15% CPU-load bar (`reports/bench.json:sessions[*].cpu_load_percent_30s_before`); Kafka's heap was `-Xms256m -Xmx512m` with default flush settings (`reports/bench.json:results.kafka.configuration`).
[^clocks]: At commit `a1444f0`: `reports/sim.json:planted_bugs.bugs[6].planted_bug` (`no-read-barrier`), profile `reports/sim.json:planted_bugs.bugs[6].by_profile[3].profile` (`clocks-3`): `reports/sim.json:planted_bugs.bugs[6].by_profile[3].seeds_where_an_invariant_fired` = 97 of `reports/sim.json:planted_bugs.bugs[6].by_profile[3].seeds` = 500. The 3 stale-leader errors are not in a report: they are the three broker seeds of `TestSeedsThatOnceFailed` (`internal/sim/debug_test.go`), clocks-3 seeds 9119 (`OFFSET_OUT_OF_RANGE` told to a reader), 9300 and 9851 (`OUT_OF_ORDER_SEQUENCE_NUMBER` told to an idempotent producer), each of which fails again when the fix is reverted; the story is `docs/BUILD_NOTES.md`, entries 20 and 21.
[^storage]: At commit `a1444f0`: `reports/storage-recovery.json:simulated_disk.trials` = 60,000, `reports/storage-recovery.json:simulated_disk.batches_synced` = 1,358,020, `reports/storage-recovery.json:simulated_disk.violations` = 0; the same checks on real files in `reports/storage-recovery.json:real_files`. Kafka's `kafka-dump-log`: `reports/matrix.json:legs.heartwood.extras.kafka-dump-log.status`.
[^pipelining]: Measured at commit `82fb90a`, medians of 5 interleaved runs of 500,000 records, `acks=1`, `--fsync always`: `reports/optimisation-pipelining.json:results.before_fsync.stats.produce_acks1_records_per_sec.median` = 33,700 to `reports/optimisation-pipelining.json:results.heartwood_fsync.stats.produce_acks1_records_per_sec.median` = 76,640, 2.27x. Same laptop, same caveats as the head-to-head. The change is `Server.pump` (`internal/server/server.go`).
[^chaos]: Three processes on the laptop, franz-go with `acks=all`, idempotent, consuming in a group: `reports/matrix.json:legs.heartwood.extras.chaos.kills` = 30, `reports/matrix.json:legs.heartwood.extras.chaos.records_acknowledged` = 43,958, `reports/matrix.json:legs.heartwood.extras.chaos.acknowledged_records_lost` = 0, `reports/matrix.json:legs.heartwood.extras.chaos.duplicates` = 0, at commit `reports/matrix.json:legs.heartwood.extras.chaos.meta.git_commit`. Rolling restart: `reports/kubernetes-rolling-ci.json:rolling.facts.records_acknowledged` = 5,315, `reports/kubernetes-rolling-ci.json:rolling.facts.acknowledged_records_lost` = 0, `reports/kubernetes-rolling-ci.json:rolling.facts.duplicates` = 0, 3 pods restarted (`reports/kubernetes-rolling-ci.json:rolling.facts.brokers[*].restarted`); CI run `reports/kubernetes-rolling-ci.json:meta.ci_run`, `scripts/ci-k8s-rolling.sh`, kind on a 2-CPU GitHub runner, `kubectl rollout restart` gated by the `/readyz` readiness probe, franz-go `acks=all` at 100 records/s. Every recorded run lost 0 (`reports/kubernetes-rolling-ci*.json`), but the first stalled for 73,211 ms (`reports/kubernetes-rolling-ci-47996516515.json:rolling.facts.longest_gap_between_acks_ms` = 73,211; see the caveats).
[^wasm]: `reports/wasm.json:native_vs_wasm.runs_same` = 9, `reports/wasm.json:native_vs_wasm.runs_different` = 0 (`scripts/wasm.sh`, Node on the development laptop), and the same on Linux in CI: `reports/wasm-ci.json:native_vs_wasm.runs_same` = 9. The demo page (`web/`, https://fahranalam04-cmd.github.io/heartwood/): `reports/web-e2e.json:e2e.runs_same` = 6 of `reports/web-e2e.json:e2e.runs_total` = 6, each run driven through the page in headless Chromium giving the same hash and verdict as `cmd/simreplay` natively (`scripts/web-e2e.sh`, on the laptop).
[^k8s]: `reports/image-ci.json:image_bytes` = 12,987,743 (13.0 MB), `reports/image-ci.json:image_user` (`65532:65532`). `reports/compose-ci.json:smoke.facts`. The stall: `reports/kubernetes-rolling-ci-47996516515.json:rolling.facts.longest_gap_between_acks_ms` = 73,211 (73 s), `reports/kubernetes-rolling-ci-47996516515.json:rolling.facts.acknowledged_records_lost` = 0. Runner size: `reports/kubernetes-rolling-ci.json:meta.cpus` = 2.
