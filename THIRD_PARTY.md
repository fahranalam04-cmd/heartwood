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
| `wasm_exec.js` from the Go distribution | the Go toolchain that builds the simulator (1.27.4 here) | BSD-3-Clause (the Go licence) | copied unmodified into `web/dist/` by `scripts/wasm.sh` (not committed); the JavaScript glue that runs the simulator's WebAssembly build |
| `golang` container image | `1.27.4-bookworm` | BSD-3-Clause (Go); Debian packages under their own licences | build stages of the `Dockerfile`; nothing from it is in the final images except the compiled binaries |
| `gcr.io/distroless/static-debian13:nonroot` container image | as published | Apache-2.0 (distroless); Debian packages under their own licences | base of both final images: CA certificates, time-zone data and a non-root user, no shell |
| franz-go (in `hw-smoke`, the CI test client image) | see `matrix/go.mod` | BSD-3-Clause | the `smoke` target of the `Dockerfile` (`matrix/smoke`) |
| Go modules that franz-go and Sarama pull in (the indirect requirements of `matrix/go.mod`, exact versions and hashes in `matrix/go.sum`): klauspost/compress; pierrec/lz4/v4; jcmturner/aescts/v2, dnsutils/v2, gofork, gokrb5/v8 and rpc/v2; hashicorp/go-uuid; eapache/go-resiliency; rcrowley/go-metrics; davecgh/go-spew; golang.org/x/crypto, x/net and x/sys | see `matrix/go.mod` | klauspost/compress: BSD-3-Clause, with Apache-2.0 for its `gzhttp` package and MIT for one internal package; pierrec/lz4: BSD-3-Clause; jcmturner/aescts, dnsutils, gokrb5 and rpc: Apache-2.0; jcmturner/gofork: BSD-3-Clause; **hashicorp/go-uuid: MPL-2.0** (weak copyleft, file-level; used unmodified); eapache/go-resiliency: MIT; rcrowley/go-metrics: BSD-2-Clause; davecgh/go-spew: ISC; golang.org/x/*: BSD-3-Clause (as each module's `LICENSE` file states) | the matrix harness, its Go client drivers and `hw-smoke` (module `matrix/`; franz-go's compression libraries are in the CI test client image); none of them is linked into the broker |
| kind, kubectl, Docker, Docker Compose | as installed on GitHub's `ubuntu-24.04` runner | Apache-2.0 | the CI jobs only |
| Fraunces and JetBrains Mono fonts, from Google Fonts | as served by `fonts.googleapis.com` | SIL Open Font License 1.1 | the demo page (`web/index.html`) loads them when it is viewed; nothing is copied into the repository, and the page falls back to system fonts without them |
| Playwright and its Chromium headless shell | 1.57.0 | Apache-2.0 (Chromium: BSD-3-Clause and the licences of its components) | `scripts/web-e2e.sh` only, installed under `$HEARTWOOD_DATA`, never in the repository |

No code was copied from another Kafka-protocol implementation. Design influences are
cited where they apply in `docs/DESIGN.md`.
