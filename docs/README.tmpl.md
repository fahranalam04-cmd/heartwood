# Heartwood

A Kafka-compatible message broker written from scratch in Go, built around a
deterministic, event-driven core. Unmodified Kafka clients and Apache Kafka's own
command-line tools are the judge of whether it works.

**How this was built.** Heartwood was built by its owner directing AI coding agents; the
code was not typed by hand. What stands behind it is outside verification, not trust in
the author: every client test must pass against real Apache Kafka before it counts
against Heartwood; the wire codec is generated from Apache Kafka's own message
definitions and checked against bytes recorded from real clients talking to real Kafka;
Kafka's own `kafka-dump-log` reads the files Heartwood writes; and each correctness
checker (codec round trip, storage recovery, crash durability, determinism, exactly-once
produce, committed offsets) has a deliberately broken variant that it is shown to catch.

**Status: milestone 2 of 5.** A single-node broker: produce (idempotent or not), fetch
with long polling, consumer groups with rebalancing, durable committed offsets, topic
create, describe and delete, offset lookup. Not yet: replication, multi-node clusters and
the fault simulator (milestone 3); benchmarks against Kafka (milestone 4); metrics,
console, container images (milestone 5). Transactions are a stretch goal. The broker
advertises only what it implements, so a client finds out in the handshake.

## Quickstart (about a minute)

Needs Go 1.27 or newer. Nothing else: the broker has no dependencies outside the standard
library.

```sh
go build -o heartwood ./cmd/heartwood
./heartwood start --listen 127.0.0.1:9092 --data ./heartwood-data
```

Then, from another terminal, with any Kafka client or with Kafka's own tools:

```sh
kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic demo --partitions 3
kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --describe --topic demo
echo "hello heartwood" | kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic demo
kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic demo \
    --group demo-group --from-beginning --max-messages 1
kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 --describe --group demo-group
```

`heartwood start --help` lists every option; `heartwood api-versions` prints what it
serves.

## Results so far

Every number below is produced by a script in this repository and stored in a file under
`reports/`; the footnote names the file and key. Numbers come from one shared Windows
laptop (see each report's `meta` block); none of them is a performance claim.

| What | Result |
|---|---|
| **Client matrix (gate G1)**: 6 unmodified clients x 18 operations = 108 cells | **@PASSED_ALL@ passed**: @PASSED@ against both Apache Kafka 4.4.0 and Heartwood on the development laptop, and @CI_PROVEN@ (topic deletion, which Kafka cannot do on Windows) against Heartwood here and against both brokers in Linux CI run @CI_RUN@; @PENDING@ waiting for CI evidence; @NOTRUN@ not attempted yet (later milestones); 3 not applicable; 0 failed [1] |
| Every advertised version of the main APIs, exercised by franz-go pinned to that version | @SWEEP_HW@ of @SWEEP_TOTAL@ (API, version) pairs pass against Heartwood and @SWEEP_K@ against Kafka (the other @SWEEP_SKIP@ are DeleteTopics, Linux CI only); on both, the proxy confirmed the pinned version on the wire [2] |
| Connected clients across a hard kill and restart of the broker | a franz-go group consumer and idempotent producer stay connected through it: @RESTART_RECORDS@ records acknowledged, consumed and in the log exactly once, on Kafka and on Heartwood [11] |
| Negative control of the retry test: same dropped responses, idempotence switched off | the checker reports duplicates on Kafka and on Heartwood, as it must [12] |
| Kafka's `kafka-dump-log` reading files Heartwood wrote | @DL_SEG@ segments, @DL_BATCH@ batches, @DL_REC@ records, @DL_IDX@ index files: all valid; its `--offsets-decoder` reads a committed offset out of Heartwood's `__consumer_offsets` [3] |
| **Codec round trip (gate G2)**: every generated message type at every valid version | @RT_TYPES@ types, @RT_PAIRS@ (type, version) pairs, @RT_VALUES@ random values, 0 failures; the planted encoding bug is caught in @RT_NEG@ pairs [4] |
| Frames recorded between real clients and real Kafka | @CAP_REQ@ requests (written by 6 clients) and @CAP_RSP@ responses (written by Kafka) decode and re-encode to identical bytes [5] |
| Record batches inside those frames | @CAP_BATCH_CLIENT@ built by clients, @CAP_BATCH_KAFKA@ served by Kafka, all five codec settings: all validate [6] |
| **Storage recovery (gate G3, storage part)**: random tail damage, then four recovery checks | @REC_TRIALS@ trials on the simulated disk and @REC_REAL@ on real files: 0 violations; @REC_SYNCED@ synced batches all kept, @REC_DISC@ unsynced batches discarded [7] |
| ... its negative control (recovery with checksum validation disabled) | caught in @REC_NEG@ of @REC_NEG_C@ trials that corrupted data [8] |
| Single-node crash durability, `fsync=always` | @CR_TRIALS@ crash trials, @CR_ACKED@ acknowledged batches, 0 lost; with `fsync=never` the same checker reports losses in @CR_NEG@ of @CR_NEG_T@ trials [9] |
| Idempotent producer, single node | @IDEM_TRIALS@ trials, @IDEM_BATCHES@ batches and @IDEM_RETRIES@ retried sends through crashes: every sequence in the log exactly once, in order; with deduplication switched off the same check fails in @IDEM_NEG@ of @IDEM_NEG_T@ trials [13] |
| Committed offsets, single node, with compaction running | @OFF_TRIALS@ crash trials: no acknowledged commit lost or regressed; with `fsync=never` the same check fires in @OFF_NEG@ of @OFF_NEG_T@ [14] |
| Determinism of the core | @DET_SEEDS@ seeds x @DET_STEPS@ steps, each run twice: identical outputs and disk bytes; a planted map-order dependence is caught in @DET_NEG@ of @DET_NEG_T@ seeds [10] |

1. `reports/matrix.json`, `summary`; per-cell status in `cells`; the table is `reports/MATRIX.md`; every cell that is not a pass is listed with its reason in `conformance/skips.json`. The Linux CI evidence is `reports/matrix-ci.json`, the artifact of workflow run @CI_RUN@ at commit `@CI_SHA@`, in which @CI_PASSED@ cells passed on both brokers and @CI_FAILED@ failed.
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

The matrix as it stands (`pass (CI)`: the Kafka leg was proven in Linux CI, not on the laptop):

@MATRIX_TABLE@

What the broker serves is in [`protocol/SUPPORTED.md`](protocol/SUPPORTED.md), generated
from the handler table.

## How it is put together

```
            real clients                     simulator (milestone 3)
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
  statically and a seeded test proves it dynamically.
- **The codec is generated** by `cmd/kgen` from Kafka's 203 JSON message definitions
  (vendored unmodified, Apache-2.0). No message codec is written by hand, including
  Heartwood's own metadata records.
- **Storage** keeps record batches exactly as produced, in Kafka's own segment and index
  formats, with CRC-32C checked on write and on recovery, group commit, and recovery that
  cuts a torn tail and nothing else.
- **Groups and offsets** are records in `__consumer_offsets`, in Kafka's own formats, and
  the idempotent producer's memory is derived from the partition log itself, so both
  survive a restart for the same reason the records do.

[`docs/DESIGN.md`](docs/DESIGN.md) is the full design, including the parts not built yet
(Raft replication, the simulator). [`docs/BUILD_NOTES.md`](docs/BUILD_NOTES.md)
records what went wrong during the build and how each problem was found.

## Limits, stated plainly

- One node. No replication and no transactions yet.
- Consumer groups speak the classic protocol only. A member with a static
  `group.instance.id` is treated as an ordinary member, offsets of long-empty groups never
  expire, and groups cannot be deleted.
- The @CI_PROVEN@ topic-deletion cells cannot run against real Kafka on the development laptop
  (Kafka on Windows shuts down when it deletes anything). Their Kafka leg is evidence from
  one Linux CI run, committed as `reports/matrix-ci.json`.
- The broker never decompresses. For a compressed batch it checks the header and
  checksum only, and an offset-by-timestamp lookup resolves to the batch, not the record.
- Topics are not created on demand; fetch sessions are not implemented (clients fall back
  to full fetches); five topic configs are supported and others are rejected.
- Durability claims are made for Linux. On Windows a directory cannot be synced, so the
  durability of newly created files rests on NTFS behaviour that was not tested.
- All results so far are from one laptop. There are no performance numbers yet.

The complete list is in `docs/DESIGN.md`, section 13.

## Reproducing the results

```sh
scripts/test.sh              # fast suite: no Kafka needed (about a minute)
scripts/fetch-kafka.sh       # the pinned Apache Kafka 4.4.0, checksum verified
scripts/setup-clients.sh     # the six clients at their pins (conformance/PINS.md)
scripts/matrix.sh -sweep     # client matrix: Kafka leg, Heartwood leg, summary
scripts/reports.sh           # protocol, storage-recovery and core reports
scripts/capture.sh           # re-record the real-traffic fixtures
```

Large downloads go under `$HEARTWOOD_DATA` (default `.data/`, git-ignored).

## Licence

MIT. Kafka's message definitions under `protocol/definitions/` are Apache-2.0; see
`THIRD_PARTY.md`.
