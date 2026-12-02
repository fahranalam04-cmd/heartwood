# Third-party material

The broker (`cmd/heartwood` and everything it imports) depends only on the Go standard
library. The items below are inputs, test tools and test clients.

## Vendored in this repository

| What | Where | Licence | Notes |
|---|---|---|---|
| Apache Kafka message definitions, tag 4.4.0 (203 JSON files, plus the upstream README describing the format) | `protocol/definitions/` | Apache-2.0 (`protocol/definitions/LICENSE`, `NOTICE`) | Unmodified; `SHA256SUMS` matches the upstream blobs at commit `1156b2752aaa28eafc0b4c4d387e63356793268d`. Input to `cmd/kgen`. The generated `kmsg/*.gen.go` files are derived from them and say so in their headers. |
| Apache Kafka group coordinator record definitions, tag 4.4.0 (4 JSON files: `OffsetCommitKey`, `OffsetCommitValue`, `GroupMetadataKey`, `GroupMetadataValue`) | `protocol/definitions-coordinator/` | Apache-2.0 (licence and notice in `protocol/definitions/`) | Unmodified, from `group-coordinator/src/main/resources/common/message/`; `SHA256SUMS` matches the upstream blobs at the same commit. Input to `cmd/kgen`: Heartwood writes `__consumer_offsets` in these formats. |

## Fetched at build or test time, not vendored

| What | Version | Licence | Used by |
|---|---|---|---|
| Apache Kafka distribution | 4.4.0 | Apache-2.0 | test oracle and baseline (`scripts/fetch-kafka.sh`) |
| franz-go, kadm, kmsg | see `matrix/go.mod` | BSD-3-Clause | matrix client and harness reader/writer |
| Sarama | see `matrix/go.mod` | MIT | matrix client |
| confluent-kafka-python (bundles librdkafka) | 2.16.2 | Apache-2.0 (librdkafka: BSD-2-Clause) | matrix client |
| kafka-python | 3.0.13 | Apache-2.0 | matrix client |
| python-snappy, cramjam, lz4, zstandard | see `matrix/clients/kafkapython/requirements.txt` | BSD, MIT, BSD, BSD-3-Clause (as their package metadata states) | codec libraries kafka-python delegates to |
| KafkaJS | 2.2.4 | MIT | matrix client |

No code was copied from another Kafka-protocol implementation. Design influences are
cited where they apply in `docs/DESIGN.md`.
