# Heartwood

A message broker written from scratch in Go that speaks Kafka's wire protocol, built
around a deterministic, event-driven core. Unmodified Kafka clients and Apache Kafka's own
command-line tools are the judge of whether it works. Scope: the generated codec covers
all 203 of Kafka's message definitions, and the broker serves 22 API keys
([`protocol/SUPPORTED.md`](protocol/SUPPORTED.md)): produce, fetch, classic consumer
groups and topic administration. No transactions, no fetch sessions.

**How this was built.** Heartwood was built by its owner directing AI coding agents
(Anthropic's Claude, through Claude Code; the commits say so); the code was not typed by
hand. What stands behind it is outside verification, not trust in
the author: every client test must pass against real Apache Kafka before it counts
against Heartwood; the wire codec is generated from Apache Kafka's own message
definitions and checked against bytes recorded from real clients talking to real Kafka;
Kafka's own `kafka-dump-log` reads the files Heartwood writes; and each correctness
checker (codec round trip, storage recovery, crash durability, determinism, exactly-once
produce, committed offsets) has a deliberately broken variant that it is shown to catch.

**Status: all five milestones built.** A broker that runs alone or as a cluster: every
partition and the cluster's metadata are replicated with Raft, a produce with `acks=all`
is answered once a quorum holds it durably, and clients fail over by themselves when a
leader dies. Idempotent produce, long-poll fetch, consumer groups with durable committed
offsets, topic create, describe and delete, offset lookup. A deterministic simulator runs
whole clusters under injected faults, with a checker and planted bugs, and runs in the
browser too. A single node has been measured against a single Apache Kafka node with
Kafka's own performance tools. Prometheus metrics, health and readiness endpoints, a web
console, a container image, a compose file and Kubernetes manifests, each exercised in
Linux CI (a rolling restart on a single-node kind cluster, not a production Kubernetes
cluster; the job's first run stalled acknowledgements for over a minute, a peer-link bug
since found and fixed: see [Limits](#limits-stated-plainly)). The broker advertises only
what it implements, so a client finds out in the handshake.

## Live demo

**[fahranalam04-cmd.github.io/heartwood](https://fahranalam04-cmd.github.io/heartwood/)**
runs the cluster simulator in your browser: the same Go code as `internal/sim`, built for
WebAssembly and run in a Web Worker, not a recording; `.github/workflows/pages.yml`
builds and deploys it. Locally, after `scripts/wasm.sh`:
`web/tools/assemble.sh .data/site && node web/test/serve.mjs .data/site`, then open
`http://127.0.0.1:8137/heartwood/` (the server mimics Pages, prefix included).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/demo-desktop-dark.jpg">
  <img alt="The demo page: three brokers drawn as tree cross-sections, with messages in flight between them, a timeline and the fault controls" src="docs/img/demo-desktop-light.jpg" width="720">
</picture>

Pull a broker's plug, drag a broker away to cut its links, stall a clock, slow a disk, or
add loss, duplicates and delay; plant one of the simulator's bugs and press **Finish and
judge**. Four guided scenarios each plant a bug (or none) and break the cluster at set
moments, and each flag the verdict lists (a few per broken invariant) has a button that
rewinds the cluster to that moment. The address bar
carries the seed, the planted bug and every input, so a copied link replays the same run,
and the hash shown is the one `cmd/simreplay` prints for the same inputs natively.
`scripts/web-e2e.sh` checks that in a headless browser: it plays each scenario and a
script of manual clicks through the page, replays each exported run natively, and
requires the same hash and verdict (`reports/web-e2e.json`).

<img alt="A caught violation: the planted ack-before-quorum bug breaks three invariants, and each flag has a button that rewinds the cluster to that moment" src="docs/img/demo-caught.jpg" width="720">

## Quickstart (about a minute)

Needs Go 1.27.4 or newer (the version in `go.mod`). Nothing else: the broker has no dependencies outside the standard
library.

<!-- quickstart: terminal -->
```sh
go build -o heartwood ./cmd/heartwood
./heartwood start --listen 127.0.0.1:9092 --admin 127.0.0.1:9644 --data ./heartwood-data
```

The web console is at http://127.0.0.1:9644/ (topics, partition leaders and replicas,
high watermarks, consumer groups and their lag, a live tail and a produce form), with
Prometheus metrics at `/metrics` and health and readiness at `/healthz` and `/readyz`.
Then, from another terminal, with any Kafka client or with Kafka's own tools (the
`bin/` directory of an Apache Kafka download):

<!-- quickstart: run -->
```sh
kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic demo --partitions 3
kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --describe --topic demo
echo "hello heartwood" | kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic demo
kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic demo \
    --group demo-group --from-beginning --max-messages 1
kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 --describe --group demo-group
```

A three-node cluster is the same binary started three times with the same `--cluster`
list (each entry is `id=client-address/peer-address`). Stop the single broker first
(Ctrl-C), then:

<!-- quickstart: stop -->
<!-- quickstart: run -->
```sh
C="1=127.0.0.1:9092/127.0.0.1:9192,2=127.0.0.1:9093/127.0.0.1:9193,3=127.0.0.1:9094/127.0.0.1:9194"
./heartwood start --node-id 1 --listen 127.0.0.1:9092 --cluster "$C" --admin 127.0.0.1:9644 --data ./data-1 &
./heartwood start --node-id 2 --listen 127.0.0.1:9093 --cluster "$C" --admin 127.0.0.1:9645 --data ./data-2 &
./heartwood start --node-id 3 --listen 127.0.0.1:9094 --cluster "$C" --admin 127.0.0.1:9646 --data ./data-3 &
until ./heartwood probe http://127.0.0.1:9644/readyz 2>/dev/null; do sleep 1; done
kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic demo3 --partitions 3 --replication-factor 3
kafka-topics.sh --bootstrap-server 127.0.0.1:9093 --describe --topic demo3
```

Kill any one of the three and clients carry on; start it again and it catches up. The
console of any node shows every partition's leader and replicas.

`heartwood start --help` lists every option; `heartwood api-versions` prints what it
serves. `scripts/quickstart.sh` runs the commands of this section, taken from this file,
and a CI job runs it on every push.

### In containers

```sh
docker build -t heartwood:dev .
docker run --rm -p 9092:9092 -p 9644:9644 heartwood:dev           # one node
docker compose -f deploy/compose.yaml up -d --wait                 # three nodes
kubectl apply -f deploy/k8s/heartwood.yaml                         # three pods (StatefulSet)
```

The image is one static binary on a distroless base, running as an unprivileged user.
In the compose file and on Kubernetes the brokers advertise their service names, so
clients run inside the same network (as the CI jobs' test client does). Kubernetes
derives each node's id from its pod's ordinal; readiness (`/readyz`) means every Raft
group on the node has a known leader, which is what a rolling restart waits for.

## Results so far

Every number below is produced by a script in this repository and stored in a file under
`reports/`; the footnote names the file and key. Numbers come from one shared Windows
laptop or, where a row says so, Linux CI (see each report's `meta` block); outside the head-to-head section further
down, none of them is a performance claim.

| What | Result | Commit |
|---|---|---|
| **Client matrix (gate G1)**: 6 unmodified clients x 18 operations = 108 cells | **@PASSED_ALL@ passed**: @PASSED@ against both Apache Kafka 4.4.0 and Heartwood on the development laptop, and @CI_PROVEN@ against Heartwood here and against both brokers in Linux CI run @CI_RUN@ (topic deletion, which Kafka cannot do on Windows, and the failover cells, whose three-broker Kafka leg was not run on the laptop); @PENDING@ waiting for CI evidence; @NOTRUN@ not attempted yet; 3 not applicable; 0 failed [1] | @AT_MATRIX@; CI: `@CI_SHA@` |
| Every advertised version of the main APIs, exercised by franz-go pinned to that version | @SWEEP_HW@ of @SWEEP_TOTAL@ (API, version) pairs pass against Heartwood and @SWEEP_K@ against Kafka (the other @SWEEP_SKIP@ are DeleteTopics, Linux CI only); on both, the proxy confirmed the pinned version on the wire [2] | @AT_MATRIX@ |
| Connected clients across a hard kill and restart of the broker | a franz-go group consumer and idempotent producer stay connected through it: @RESTART_RECORDS@ records acknowledged, consumed and in the log exactly once, on Kafka and on Heartwood [11] | @AT_MATRIX@ |
| Negative control of the retry test: same dropped responses, idempotence switched off | the checker reports duplicates on Kafka and on Heartwood, as it must [12] | @AT_MATRIX@ |
| Kafka's `kafka-dump-log` reading files Heartwood wrote | @DL_SEG@ segments, @DL_BATCH@ batches, @DL_REC@ records, @DL_IDX@ index files: all valid; its `--offsets-decoder` reads a committed offset out of Heartwood's `__consumer_offsets` [3] | @AT_MATRIX_HW@ |
| **Codec round trip (gate G2)**: every generated message type at every valid version | @RT_TYPES@ types, @RT_PAIRS@ (type, version) pairs, @RT_VALUES@ random values, 0 failures; the planted encoding bug is caught in @RT_NEG@ pairs [4] | @AT_PROTOCOL@ |
| Frames recorded between real clients and real Kafka | @CAP_REQ@ requests (written by 6 clients) and @CAP_RSP@ responses (written by Kafka) decode and re-encode to identical bytes [5] | @AT_PROTOCOL@ |
| Record batches inside those frames | @CAP_BATCH_CLIENT@ built by clients, @CAP_BATCH_KAFKA@ served by Kafka, all five codec settings: all validate [6] | @AT_PROTOCOL@ |
| **Storage recovery (gate G3, storage part)**: random tail damage, then four recovery checks | @REC_TRIALS@ trials on the simulated disk and @REC_REAL@ on real files: 0 violations; @REC_SYNCED@ synced batches all kept, @REC_DISC@ unsynced batches discarded [7] | @AT_STORAGE@ |
| ... its negative control (recovery with checksum validation disabled) | caught in @REC_NEG@ of @REC_NEG_C@ trials that corrupted data [8] | @AT_STORAGE@ |
| Single-node crash durability, `fsync=always` | @CR_TRIALS@ crash trials, @CR_ACKED@ acknowledged batches, 0 lost; with `fsync=never` the same checker reports losses in @CR_NEG@ of @CR_NEG_T@ trials [9] | @AT_CORE@ |
| Idempotent producer, single node | @IDEM_TRIALS@ trials, @IDEM_BATCHES@ batches and @IDEM_RETRIES@ retried sends through crashes: every sequence in the log exactly once, in order; with deduplication switched off the same check fails in @IDEM_NEG@ of @IDEM_NEG_T@ trials [13] | @AT_CORE@ |
| Committed offsets, single node, with compaction running | @OFF_TRIALS@ crash trials: no acknowledged commit lost or regressed; with `fsync=never` the same check fires in @OFF_NEG@ of @OFF_NEG_T@ [14] | @AT_CORE@ |
| **Simulator campaign (gate G3)**: whole clusters under crashes with lost and torn writes, partitions, message loss, duplication, delay and reordering, slow disks, stalled clocks; seven invariants checked, plus an eighth that fires when a node fails one of its own internal checks | @SIM_SEEDS@ seeds over @SIM_PROFILES@ cluster profiles, @SIM_OPS@ client operations, @SIM_FAULTS@ faults injected (@SIM_CRASHES@ crashes, @SIM_PARTITIONS@ partitions, @SIM_PAUSES@ slow-disk pauses, @SIM_STALLS@ stalled clocks, @SIM_LOST@ messages lost, @SIM_DUP@ duplicated): @SIM_VIOL@ seeds with an invariant violation, @SIM_STUCK@ that did not converge after healing [15] | @AT_SIM@ |
| ... its negative controls: seven bugs planted behind test-only flags, same seeds | see the table below [16] | @AT_SIM@ |
| Determinism of whole clusters | @SIMDET_PAIRS@ (profile, seed) pairs each run twice, @SIMDET_EVENTS@ events per pass: @SIMDET_DIFF@ differing; the planted map-order dependence was noticed in @SIMDET_NEG@ of @SIMDET_PAIRS@ in the committed run (it rests on Go's random map order, so whether a pair shows it is a matter of chance; the test requires at least one) [17] | @AT_SIM@ |
| **Real processes (gate G3)**: three Heartwood brokers on the laptop, hard-killed and restarted one at a time under a franz-go producer (`acks=all`, idempotent) and consumer group | @CHAOS_KILLS@ kills, @CHAOS_ACKED@ records acknowledged, @CHAOS_LOST@ lost, @CHAOS_DUP@ duplicates, @CHAOS_UNKNOWN@ sends with unknown outcome; the group consumed all but @CHAOS_MISSED@ of the acknowledged records [18] | @AT_CHAOS@ |
| ... the same with real network partitions (Linux CI, on request): nodes cut off from each other with iptables while clients still reach them | latest run: @CP_KILLS@ kills and @CP_PARTS@ partitions, @CP_ACKED@ records acknowledged, @CP_LOST@ lost, @CP_DUP@ duplicates, @CP_UNKNOWN@ sends with unknown outcome; @CP_RUNS@ of @CP_RUNS@ recorded runs passed [19] | `@CP_SHA@` |
| Determinism of the core | @DET_SEEDS@ seeds x @DET_STEPS@ steps, each run twice: identical outputs and disk bytes; a planted map-order dependence was caught in @DET_NEG@ of @DET_NEG_T@ seeds in the committed run (by chance, as above) [10] | @AT_CORE@ |
| **Rolling restart, rehearsed (gate G5)**: three brokers on the laptop, each stopped and restarted in turn, the next only once `/readyz` says the last is ready, under the CI jobs' franz-go client (`acks=all`, idempotent, consuming in a group) | all @ROLL_RESTARTED@ restarted; @ROLL_ACKED@ records acknowledged, @ROLL_LOST@ lost, @ROLL_DUP@ duplicates, @ROLL_UNKNOWN@ sends with unknown outcome, longest wait between two acknowledgements @ROLL_GAP@ ms; then the compose job's smoke test: @ROLL_SMOKE@ records produced and consumed in a group, each exactly once. Local processes, not Kubernetes: the Kubernetes version is three rows down [20] | @AT_ROLL@ |
| Container image (Linux CI): the `Dockerfile` built and run alone | @IMG_MB@ MB, runs as user `@IMG_USER@` (non-root); @IMG_CHECKS@ of @IMG_CHECKS@ checks passed: version, user, Docker health check healthy, `/readyz`, `/healthz`, `heartwood_ready 1` in `/metrics`, the console page [23] | `@M5_SHA@` |
| Compose (Linux CI): three brokers from `deploy/compose.yaml`, the franz-go smoke client inside their network | @COMPOSE_ACKED@ records acknowledged, @COMPOSE_CONSUMED@ consumed in a group, 0 missing, 0 duplicates; @COMPOSE_LEADERS@ of @COMPOSE_GROUPS@ Raft groups had a leader [24] | `@M5_SHA@` |
| **Rolling restart on Kubernetes (Linux CI)**: the 3-replica StatefulSet of `deploy/k8s/heartwood.yaml` on a single-node kind cluster (Kubernetes @K8S_KUBE@) inside a 2-CPU CI runner; `kubectl rollout restart`, each pod replaced only once the previous one passed `/readyz`, under the same franz-go client running in a pod (`acks=all`, idempotent, consuming in a group, 100 records/s) | all @K8S_RESTARTED@ pods replaced; @K8S_ACKED@ records acknowledged, @K8S_LOST@ lost, @K8S_DUP@ duplicates, @K8S_UNKNOWN@ sends with unknown outcome, longest wait between two acknowledgements @K8S_GAP@ ms. Over all @K8S_RUNS@ recorded runs of this job: 0 lost, 0 duplicates, but in the first, acknowledgements stopped for @STALL_GAP_MS@ ms while the pods were replaced (a real stall; its cause, peer links that kept a replaced pod's vanished address, was found and fixed: in the @K8S_NEW_COUNT@ runs of the fixed build the longest gap was @K8S_NEW_MAX_GAP@ ms, in @STALL_AFTER_REPS@ repetitions of it in a separate workflow @STALL_AFTER_MAX_GAP_MS@ ms, and a run now fails past @GAP_BOUND_S@ s; see the limits) [25] [26] | `@M5_SHA@` |
| **The simulator in the browser (gate G6)**: the same Go code built for WebAssembly, driven through its JavaScript API under Node | @WASM_SAME@ of @WASM_RUNS@ scripted runs (manual crashes, partitions, stalled clocks, slow disks, a planted bug; two of them whole profile runs whose hashes were pinned before the browser build existed) give the same result for every call as the native build; @WASM_MB@ MB, @WASM_GZ_MB@ MB gzipped. On Linux in CI: @WASM_CI_SAME@ of @WASM_CI_RUNS@ the same [21] | @AT_WASM@; CI: `@M5_SHA@` |
| The quickstart above, run by a script that takes the commands from this file | @QS_COMMANDS@ commands, one node then three, all succeeded in @QS_SECONDS@ s on a fresh clone; on Linux in CI, exactly as written: @QS_CI_COMMANDS@ commands in @QS_CI_SECONDS@ s [22] | `@QS_COMMIT@`; CI: `@M5_SHA@` |

The last column is the commit each report was made at (its `meta.git_commit`, or for CI the
commit the workflow ran). The core, codec, storage and simulator reports were not re-run
after the peer-link fix (`38fbe41`), which changed only `internal/server/peers.go`, code
none of them runs.

1. `reports/matrix.json`, `summary`; per-cell status in `cells`; the table is `reports/MATRIX.md`; every cell that is not a pass is listed with its reason in `conformance/skips.json`. The Linux CI evidence is `reports/matrix-ci.json`, the artifact of workflow run @CI_RUN@ at commit `@CI_SHA@`, in which @CI_PASSED@ cells passed on both brokers and @CI_FAILED@ failed. On the laptop the Heartwood leg was run twice at `7f23655`: in the first run one cell, kafka-python `fetch-latest`, failed because the Python client process crashed while closing its connections; the committed leg is the second, complete run, and the failure, with what was done to find out whether it was the broker, is `docs/BUILD_NOTES.md` entry 28.
2. `reports/matrix.json`, `legs.heartwood.extras.version-sweep` and `legs.kafka.extras.version-sweep`.
3. `reports/matrix.json`, `legs.heartwood.extras.kafka-dump-log`.
4. `reports/protocol.json`, `round_trip` and `round_trip_negative_control`.
5. `reports/protocol.json`, `captured_frames`.
6. `reports/protocol.json`, `captured_record_batches`.
7. `reports/storage-recovery.json`, `simulated_disk` and `real_files`.
8. `reports/storage-recovery.json`, `negative_control`.
9. `reports/core.json`, `crash_durability` and `crash_durability_negative_control` (simulated disk).
10. `reports/core.json`, `determinism` and `determinism_negative_control` (single node; the cluster simulator is milestone 3).
11. `reports/matrix.json`, `legs.kafka.extras.restart-under-clients` and `legs.heartwood.extras.restart-under-clients`.
12. `reports/matrix.json`, `legs.kafka.extras.idempotence-negative-control` and `legs.heartwood.extras.idempotence-negative-control`.
13. `reports/core.json`, `idempotent_producer` and `idempotent_producer_negative_control` (simulated disk).
14. `reports/core.json`, `committed_offsets_crash` (simulated disk).
15. `reports/sim.json`, `campaign` (per profile: parameters, seeds, operations, faults, violations).
16. `reports/sim.json`, `planted_bugs`.
17. `reports/sim.json`, `determinism` and `determinism_negative_control`.
18. `reports/matrix.json`, `legs.heartwood.extras.chaos`.
19. `reports/chaos-partitions-ci.json`, `legs.heartwood.extras.chaos-partitions`: the artifact of CI run @CP_RUN@ at commit `@CP_SHA@` (`scripts/chaos-partitions.sh`, the `chaos-partitions` job, which runs only on request). It cannot run on the Windows development machine. Every run of the job is committed, the latest as that file and the others as `reports/chaos-partitions-ci-<run>.json`: @CP_RUN_LIST@. All passed with 0 lost and 0 duplicates. Those @CP_RUNS@ runs are all the evidence there is for it.
20. `reports/rolling-local.json`, `rolling.facts` and `smoke.facts` (`scripts/rolling-local.sh`). On Windows a plain kill ends the process without a clean shutdown, which is harsher than the SIGTERM a Kubernetes rolling restart sends.
21. `reports/wasm.json`: `native_vs_wasm.runs_same`, `native_vs_wasm.runs`, `wasm_bytes`, `wasm_gzip_bytes` (`scripts/wasm.sh`; the scenarios are `web/test/scenarios.json`). Linux: `reports/wasm-ci.json`, the same keys, from the `wasm` job of CI run @M5_RUN@.
22. `reports/quickstart.json`: `extracted.commands`, `seconds`, `meta.git_commit` (`scripts/quickstart.sh`). On the laptop every port was moved up by 10000 (it keeps 9092 and 9093 for other work) and Kafka's tools ran through their Windows launchers (`bin/windows/*.bat`), from a copy of Kafka at a shorter path (`QUICKSTART_KAFKA_HOME`), because the launchers overflow Windows' command-line limit from a long one (the first attempt at this commit failed that way; `docs/BUILD_NOTES.md`, entry 28); the CI job runs the commands exactly as written. Linux: `reports/quickstart-ci.json`, `extracted.commands` and `seconds`, from the `quickstart` job of CI run @M5_RUN@ at `@M5_SHA@`.
23. `reports/image-ci.json`: `image_bytes`, `image_user`, `checks` (`scripts/ci-image.sh`, the `image` job of CI run @M5_RUN@ at `@M5_SHA@`).
24. `reports/compose-ci.json`: `smoke.facts` and `raft_leaders` / `raft_groups` (`scripts/ci-compose-smoke.sh`, the `compose` job of the same run).
25. `reports/kubernetes-rolling-ci.json`, `rolling.facts` (`scripts/ci-k8s-rolling.sh`, the `kubernetes` job of the same run; the client is `hw-smoke rolling`, `matrix/smoke/main.go`, started by `deploy/k8s/rolling-test-job.yaml`). The client decides the verdict: every acknowledged record must be in the log exactly once, read back independently at the end. `kubectl rollout restart` replaces the pods with the same image, so this is a restart, not a version upgrade, and kind runs every "node" in one container on one machine. Every recorded run of the job is committed, the latest as that file and the others as `reports/kubernetes-rolling-ci-<run>.json`; all @K8S_RUNS@ passed with 0 lost and 0 duplicates. @K8S_OLD_COUNT@ ran the old peer links, with no bound on the gap between acknowledgements, which is how the stalled one passed: @K8S_OLD_LIST@. The other @K8S_NEW_COUNT@ ran the fixed peer links (`38fbe41`) with the client failing a run whose gap exceeds `-max-gap` (`rolling.facts.max_gap_ms`, @GAP_BOUND_S@ s in the Job, derived in `docs/DESIGN.md` 10.2): @K8S_NEW_LIST@. (Run, commit and `longest_gap_between_acks_ms` for each.) The stalled run is `reports/@STALL_REPORT@.json`, the job's first execution: `acks_per_10s` [@STALL_BUCKETS@], all @STALL_ACKED@ records eventually acknowledged.
26. The stall's investigation (`docs/BUILD_NOTES.md` 26): `reports/kubernetes-stall-before-*.json` (CI runs @STALL_BEFORE_RUNS@: the unfixed broker of `99a2d9e`, which only adds diagnostics) and `reports/kubernetes-stall-after-*.json` (runs @STALL_AFTER_RUNS@: the fixed broker), each a run of `.github/workflows/k8s-stall.yml` repeating the rolling restart on fresh StatefulSets, turned into a report by `scripts/k8s-stall-report.sh`. Keys: `evidence.repetitions`, `evidence.stalled` (longest gap over `evidence.bound_ms`), `evidence.max_longest_gap_ms`, `evidence.reps_with_a_link_kept_over_1s_after_its_peer_closed`, `evidence.longest_kept_after_peer_closed_s`, `evidence.reps[*].seconds_between_replacements`. Before: @STALL_BEFORE_REPS@ repetitions, @STALL_BEFORE_STALLED@ over the bound, longest gap @STALL_BEFORE_MAX_GAP_MS@ ms, and in @STALL_BEFORE_KEPT@ of them a broker kept a peer link up to @STALL_BEFORE_KEPT_MAX_S@ s after the far end had closed it; @STALL_BEFORE_SLOW_STEPS@ of @STALL_BEFORE_STEPS@ steps of the rollout (one pod's deletion to the next) took 10 s or more, up to @STALL_BEFORE_STEP_S@ s. After: @STALL_AFTER_REPS@ repetitions, @STALL_AFTER_STALLED@ over the bound, longest gap @STALL_AFTER_MAX_GAP_MS@ ms, @STALL_AFTER_KEPT@ with such a link, @STALL_AFTER_SLOW_STEPS@ of @STALL_AFTER_STEPS@ steps 10 s or more (@STALL_AFTER_STEP_S@ s, a slow container start according to the pod watch in `docs/BUILD_NOTES.md` 26); @STALL_AFTER_LOST@ acknowledged records lost, @STALL_AFTER_DUP@ duplicates. The laptop reproduction is `TestRollingRestartWhenReplacedPeersVanish` (`internal/server/peers_test.go`).

Planted bugs: how often a checker invariant fired over the first @PLANT_SEEDS@ seeds of
each profile (the same seeds the campaign uses), and which invariants. A run that only
failed to converge is not counted as a detection. Invariants: 1 no acknowledged record
lost, 2 offsets gap-free and ordered as acknowledged, 3 no duplicates from an idempotent
producer, 4 committed offsets never regress, 5 one leader per term, 6 replicas'
committed prefixes agree, 7 a crash forgets nothing acknowledged, 8 a node failed an
internal check.

@PLANT_TABLE@

Some rows are low and are left in, because a table in which every planted bug scored
100% would say more about the choice of bugs than about the checker (`docs/DESIGN.md`
6.9, `docs/BUILD_NOTES.md` 17 and 20):

- `commit-old-term` is never caught: a leader's marker always travels in the same message
  as the older entries it protects, so the rule the flag removes is never the deciding
  one in this design.
- `no-term-check` is caught rarely: a leader that cannot reach a quorum steps down within
  two election timeouts, so a stale leader seldom lives long enough to be believed.
- `no-read-barrier` is caught only where clocks stall (the `clocks-3` profile, and now and
  then the five-node one). With healthy clocks a deposed coordinator steps down before
  its successor can acknowledge anything, so there is nothing stale to read; the barrier
  is what keeps that true when a clock cannot be trusted, and a stalled clock plus a
  client that reads from every node is what it took to show it.

### Head to head with Apache Kafka (gate G4)

One node against one node on the development laptop, driven by Kafka's own
`kafka-producer-perf-test`, `kafka-consumer-perf-test` and `kafka-e2e-latency` with
identical arguments (@BENCH_RECORDS@ records of 1 KiB per test). Each cell is the median
of @BENCH_RUNS@ runs with the lowest and highest in brackets. The brokers ran one at a
time, each run on a fresh data directory, interleaved run by run so that drift in the
machine's load hit both; nothing was deleted during a run. `scripts/bench.sh` produces
`reports/bench.json`, which holds every session and the tail of each tool's output.

**Measured at `@BENCH_SHA@` (@BENCH_DATE@) and not re-measured since.** The code has
changed after that commit (`git diff @BENCH_SHA@ -- internal cmd`), among other things
the peer-link transport (`38fbe41`) and per-request metrics. The transport is not on this
benchmark's path: a single node never opens a peer link (`server.Start` calls
`startPeers` only when `--cluster` lists more than one node, `internal/server/server.go`),
and the benchmark starts each broker without `--cluster`
(`benchContenders`, `matrix/runner/bench.go`). The metrics are on its path (a clock read
and a few atomic adds per request) and their cost was not measured. The optimisation rows
further down were measured at `@OPT_A_SHA@` and `@OPT_B_SHA@`.

@BENCH_TABLE@

@BENCH_TARGETS@

The same data run by run (CPU load of the whole machine in the 30 seconds before the
session, then records per second):

@BENCH_RUN_TABLE@

How to read it, and what it does not show:

- **Durability is like for like only between the first two columns, and there it is
  page-cache durability on both sides.** Kafka by default does not fsync per batch, so it
  is compared with Heartwood's `--fsync never`: in the producer comparison neither broker
  has forced a record to disk when it acknowledges it, and a power cut could lose
  acknowledged records on either. The third column is Heartwood's default, where every
  acknowledgement waits for an fsync; it is not comparable with the first.
- **This is a shared Windows laptop, not a benchmark rig, and it was not quiet.** Other
  work was running on it. The harness wanted a total CPU load of at most @BENCH_QUIET@%
  before a session and, by a rule fixed in its code beforehand, settled for up to 30%
  after waiting ten minutes: @BENCH_LOAD_ABOVE@ of the @BENCH_SESSIONS@ sessions started
  above @BENCH_QUIET@% (range @BENCH_LOAD_MIN@% to @BENCH_LOAD_MAX@%, median
  @BENCH_LOAD_MEDIAN@%). The run-by-run table shows what that did: most sessions of
  the first two runs were slower than the later ones, Kafka's consumer by a factor of
  three and one `--fsync always` producer session likewise. No run was dropped and none
  was repeated; the medians include them.
- **The consumer figures are a tie**, not a win: in the three quieter runs Kafka and
  Heartwood read at the same rate, and the tool, not either broker, is likely the limit.
- **Kafka ran handicapped.** Its heap was capped at 512 MiB (256 MiB initial), the
  setting this project uses for it everywhere on a 16 GB laptop, against a 1 GiB default
  and the several gigabytes its documentation recommends; a JVM that tight may spend
  more of its time collecting garbage (not measured here). Windows is also not the platform Kafka is built for. Each session measures `acks=1` first, on a freshly started JVM, which is why
  Kafka's `acks=all` figure comes out slightly higher than its `acks=1`. Read the ratios
  as "the same order of magnitude, and on this workload Heartwood is ahead", not as a law.
- **One partition, one producer, one consumer.** The broker's core is single-threaded;
  this workload does not ask it to scale across cores, and Kafka's design does. The
  three-node comparison, a stretch goal, was not attempted.
- **Download:** Kafka's distribution archive is @DL_KAFKA_MB@ MB (and needs a JVM);
  the Heartwood binary the benchmark ran is @DL_HW_MB@ MB.

What the numbers led to. The three targets were met by the first measurement, so the
work went where Heartwood was weakest, its own default: with `--fsync always` every
request of a connection waited for its own fsync. Each change below was measured against the build before it, the two
builds interleaved run by run (@OPT_A_RUNS@ runs of @OPT_A_RECORDS@ records, median with
lowest and highest in brackets):

@OPT_TABLE@

@OPT_B_NOTE@

Not attempted: zero-copy fetch (the consumer test gives no reason to), and the
three-node comparison.

The matrix as it stands (`pass (CI)`: the Kafka leg was proven in Linux CI, not on the laptop):

@MATRIX_TABLE@

What the broker serves is in [`protocol/SUPPORTED.md`](protocol/SUPPORTED.md), generated
from the handler table.

## Operating it

- **`--admin host:port`** serves, over plain HTTP with no authentication (bind it to a
  private address): `/metrics` in Prometheus text format (requests and a latency
  histogram per API, bytes in and out, connections, per Raft group log size, offsets, high
  watermark, term and leader, per consumer group members, committed offsets and lag);
  `/healthz` (the process is alive and its loop answers); `/readyz` (every Raft group on
  the node has a known leader, the signal a rolling restart waits for); and the console at
  `/`, embedded in the binary with no build step: topics, partition leaders and replicas,
  high watermarks, consumer groups and lag, a live tail and a produce form.
- **Logs** are structured (`--log-format text|json`, `--log-level`), each line with the
  node id; the container image logs JSON.
- **Containers**: `Dockerfile` (distroless, non-root, no shell; `heartwood probe` is the
  health check), `deploy/compose.yaml` (three nodes), `deploy/k8s/heartwood.yaml`
  (StatefulSet with stable identities, a headless service, startup, liveness and
  readiness probes, a disruption budget). See [In containers](#in-containers).
- **CI jobs, on every push** (`.github/workflows/ci.yml`), each printing versions and, on
  failure, pod descriptions and broker logs, and uploading a JSON report: `image` builds
  and runs the image; `compose` runs the three-node cluster with the franz-go smoke client
  inside its network (produce, then consume in a group); `kubernetes` restarts the
  StatefulSet on kind under an `acks=all` producer and checks no acknowledged record was
  lost; `quickstart` runs this README's quickstart; `wasm` checks the browser build.
  The development laptop has no Docker, so CI is the only place the container jobs have
  run. As of run @M5_RUN@ (@M5_DATE@) they had passed in each of the @K8S_RUNS@ runs
  since they were added, the runs footnote 25 lists (the results in the table above are
  from run @M5_RUN@ [21-25]): a handful of runs on GitHub's `ubuntu` runners, not
  operation in production.
- **The simulator in the browser**: `scripts/wasm.sh` builds it into `web/dist`, then
  serve `web/` (`python -m http.server -d web 8000`) and open the plain test page,
  `http://localhost:8000/lab.html?seed=7&profile=manual-3` (the [live demo](#live-demo)
  page is assembled and served as that section says). Step or run virtual time, crash nodes
  (losing or tearing unsynced writes), cut the network, stall a clock, slow a disk, switch
  on a planted bug, and ask for the verdict, which names the broken invariant and the
  events that led to it. The API is in [`web/API.md`](web/API.md).

## How it is put together

```
     real clients, admin HTTP, console          simulator (native or WebAssembly)
                 |                                   |
   internal/server (sockets, files, clock)    seeded virtual world
                 \                                   /
                  +-------- internal/core ----------+
                  |  one single-threaded state machine: events in, outputs out
                  |  metadata log -> topics;  partitions -> log + epoch + high watermark
                  |  nothing that writes is answered until a commit event completes it
                  +----------+----------------------+
                             |
       kmsg (generated codec)   internal/record (batches)   internal/storage (segmented log)
                                                             on storage.FS: real disk or MemFS
```

- **The core is deterministic.** It never reads a clock, opens a socket, starts a
  goroutine or iterates a map where order could matter. Time arrives on events, the disk
  is an interface, randomness is a seeded generator. `internal/detlint` enforces this
  statically and a seeded test checks it dynamically.
- **The codec is generated** by `cmd/kgen` from Kafka's 203 JSON message definitions
  (vendored unmodified, Apache-2.0). No message codec is written by hand, including
  Heartwood's own metadata records.
- **Storage** keeps record batches exactly as produced, in Kafka's own segment and index
  formats, with CRC-32C checked on write and on recovery, group commit, and recovery that
  cuts a torn tail and nothing else.
- **Replication** is Raft, one group per partition plus one for metadata, with the
  partition's own log as the Raft log: entries are the record batches, and a new leader's
  no-op is a zero-width epoch marker, so offsets stay exactly what Kafka's would be.
- **The simulator** (`internal/sim`) runs N cores on N simulated disks from one seed, and
  is held to the same no-clock, no-goroutine, no-map-order rules as the core. A session
  driven by hand is a pure function of its seed and the list of calls that changed it, so
  the browser build can be checked against the native one call by call.
- **The admin listener** reads the core without locks: an HTTP handler posts a closure to
  the loop that owns the core, which runs it between two events.
- **Groups and offsets** are records in `__consumer_offsets`, in Kafka's own formats, and
  the idempotent producer's memory is derived from the partition log itself, so both
  survive a restart for the same reason the records do.

[`docs/DESIGN.md`](docs/DESIGN.md) is the full design. [`docs/BUILD_NOTES.md`](docs/BUILD_NOTES.md)
records what went wrong during the build and how each problem was found, and
[`docs/INTERVIEW_NOTES.md`](docs/INTERVIEW_NOTES.md) answers the questions an interviewer
would ask, from the code.

## Limits, stated plainly

- No transactions.
- **A rolling restart on Kubernetes once stalled producers for over a minute; the cause is
  fixed, and the test is now bounded.** In the first recorded run of the `kubernetes` job
  (run @STALL_RUN@), no record was acknowledged for @STALL_GAP_MS@ ms from the moment the
  third pod was replaced, and Kubernetes reported every pod unready for about 70 s; nothing
  was lost. The cause was a peer link that only wrote: a broker with nothing to send to a
  replaced pod kept its link to the pod's vanished IP, and when it needed that link for its
  votes they went into a send buffer for about a minute (`docs/BUILD_NOTES.md`, entry 26).
  Links now read a ping from their peer and are replaced within one election timeout. That
  73 s stall itself was never reproduced on Kubernetes: the evidence is the dead links seen
  in @STALL_BEFORE_KEPT@ of @STALL_BEFORE_REPS@ repetitions of the unfixed build and in
  @STALL_AFTER_KEPT@ of @STALL_AFTER_REPS@ of the fixed one, and a laptop test that
  reproduces the stall. The client now fails a run in which acknowledgements stop for more
  than @GAP_BOUND_S@ s. Still no zero-downtime claim: replacing a leader's pod costs an
  election and the client's metadata refresh, and a client can spend franz-go's 10 s dial
  timeout on the replaced pod's dead address: the longest gap in the fixed build's
  repetitions, @STALL_AFTER_MAX_GAP_MS@ ms, was one leader loss whose timing matches that,
  against @STALL_BEFORE_MAX_GAP_MS@ ms before the fix [25] [26].
- The container image, compose file and Kubernetes manifests have run only in GitHub
  Actions (no Docker on the development laptop), on a single-node kind cluster for
  Kubernetes. The admin listener and console have no authentication.
- The `matrix` job's three-broker step failed in three runs (47573844850, and both
  attempts of 47996516515) with a broker (Kafka's node 2, and once Heartwood's node 2 as
  well) exiting during start-up; the cause was never captured, and the changes made since
  are a guess at it. As of run 48057278539 (2026-12-08) the step has passed in every run
  since: 48003645539 (still on the old ports), 48006616289, 48009512786, 48014953942,
  48053726547 and 48057278539; in 48049307889 it did not run, because the step before it
  failed (`docs/BUILD_NOTES.md`, entry 27). The old ports also passed once, so those passes
  are not proof the cause is gone (`docs/BUILD_NOTES.md`, entry 25).
- A cluster's node list is fixed when it is first started, and every partition is
  replicated on every node: a topic asked for with a smaller replication factor gets the
  cluster size (and says so), a larger one is refused. No reassignment.
- A replica that falls behind the oldest record its leader still has (retention ran while
  it was down) cannot catch up; that needs the equivalent of a snapshot install.
- The offsets log is compacted on a single node only; in a cluster it grows.
- Consumer groups speak the classic protocol only. A member with a static
  `group.instance.id` is treated as an ordinary member, offsets of long-empty groups never
  expire, and groups cannot be deleted.
- The topic-deletion cells cannot run against real Kafka on the development laptop
  (Kafka on Windows shuts down when it deletes anything), and the failover cells need
  three Kafka JVMs, which the laptop only has memory for some of the time. Where a Kafka
  leg was not run here, it is evidence from one Linux CI run, committed as
  `reports/matrix-ci.json`; `reports/MATRIX.md` marks those cells.
- The broker never decompresses. For a compressed batch it checks the header and
  checksum only, and an offset-by-timestamp lookup resolves to the batch, not the record.
- Topics are not created on demand; fetch sessions are not implemented (clients fall back
  to full fetches); five topic configs are supported and others are rejected.
- Durability claims are made for Linux. On Windows a directory cannot be synced, so the
  durability of newly created files rests on NTFS behaviour that was not tested.
- All results are from one laptop, plus Linux CI where a footnote says so. The
  performance comparison is one node, one partition, one producer; it says nothing about
  clusters or many partitions.

The complete list is in `docs/DESIGN.md`, section 14.

## Reproducing the results

```sh
scripts/test.sh              # fast suite: no Kafka needed (about a minute)
scripts/fetch-kafka.sh       # the pinned Apache Kafka 4.4.0, checksum verified
scripts/setup-clients.sh     # the six clients at their pins (conformance/PINS.md)
scripts/matrix.sh -sweep     # client matrix: Kafka leg, Heartwood leg, summary
scripts/reports.sh           # protocol, storage-recovery, core and simulator reports
scripts/cluster.sh           # failover cells and the hard-kill test on three brokers
scripts/bench.sh             # the head-to-head against Kafka (about an hour, quiet machine)
scripts/capture.sh           # re-record the real-traffic fixtures
scripts/rolling-local.sh     # rolling restart of three local brokers under hw-smoke
scripts/quickstart.sh        # the quickstart commands of this README, taken from it
scripts/wasm.sh              # browser build of the simulator, checked against the native one
```

`scripts/ci-image.sh`, `scripts/ci-compose-smoke.sh` and `scripts/ci-k8s-rolling.sh` are
the container jobs; they need Docker (and kind and kubectl for the last).

Large downloads go under `$HEARTWOOD_DATA` (default `.data/`, git-ignored).

## Licence

MIT. Kafka's message definitions under `protocol/definitions/` are Apache-2.0; see
`THIRD_PARTY.md`.
