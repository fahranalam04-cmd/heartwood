# Pinned external oracles, clients and inputs

Everything Heartwood is judged against, at an exact version. `scripts/fetch-kafka.sh`
and `scripts/setup-clients.sh` fetch them at these pins into `$HEARTWOOD_DATA`.

| What | Pin | Source | Used for |
|---|---|---|---|
| Apache Kafka (broker and command-line tools) | 4.4.0, Scala 2.13 build, `kafka_2.13-4.4.0.tgz`, commit `1156b2752aaa28eafc0b4c4d387e63356793268d` | https://downloads.apache.org/kafka/4.4.0/ | the oracle for every matrix cell; the java-tools client; the G4 baseline |
| ... its SHA-512 | `f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb` | published `.sha512` file | checked by `scripts/fetch-kafka.sh` |
| Kafka message definitions | tag `4.4.0`, directory `clients/src/main/resources/common/message/`, 203 JSON files | https://github.com/apache/kafka | input to the codec generator; vendored in `protocol/definitions/`, checked by `protocol/definitions/SHA256SUMS` |
| Kafka group coordinator record definitions | tag `4.4.0`, directory `group-coordinator/src/main/resources/common/message/`, 4 JSON files (offset commit and classic group metadata, key and value) | https://github.com/apache/kafka | the format of Heartwood's `__consumer_offsets` records; vendored in `protocol/definitions-coordinator/`, checked by its `SHA256SUMS`; read back by Kafka's `kafka-dump-log --offsets-decoder` |
| franz-go | v1.22.3 (kmsg v1.15.1, kadm v1.20.0) | Go module proxy, `matrix/go.mod` | matrix client; the harness's independent reader and writer |
| Sarama | v1.62.0 | Go module proxy, `matrix/go.mod` | matrix client |
| confluent-kafka-python | 2.16.2 (bundles librdkafka 2.16.0) | PyPI, `matrix/clients/confluent/requirements.txt` | matrix client |
| kafka-python | 3.0.13, with the codec libraries it delegates to: python-snappy 0.7.3, cramjam 2.14.0, lz4 4.4.5, zstandard 0.25.0 | PyPI, `matrix/clients/kafkapython/requirements.txt` | matrix client |
| KafkaJS | 2.2.4 | npm, `matrix/clients/kafkajs/package-lock.json` | matrix client |

Runtimes used on the development laptop: Go 1.27.4, Java 19.0.2, Python 3.14.2 (uv 0.12.5),
Node 24.12.0. CI records its own in each report's `meta` block.
