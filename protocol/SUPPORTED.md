# API keys and versions Heartwood serves

Generated from the handler table in `internal/core/apis.go` by `heartwood api-versions --markdown`. Do not edit.
This is exactly what the broker's ApiVersions response advertises; a test fails if the three ever differ.

| Key | API | Served versions | Kafka 4.4.0 defines | Where the range comes from |
|---:|---|---|---|---|
| 0 | Produce | 7-13 | 3-13 | min: KafkaJS sends v7. max: v13, topic ids implemented. Kafka itself advertises 0-13 while rejecting 0-2, a workaround for old librdkafka releases (KAFKA-18659); the librdkafka 2.16.0 in the matrix passes every cell against 7-13, so the workaround is not copied. |
| 1 | Fetch | 12-18 | 4-18 | min: Sarama and kafka-python send v12 (KafkaJS's v11 arrives with consumer groups in M2). max: v18; the fields added after v13 concern follower replicas and tiered storage, which a consumer fetch does not use. |
| 2 | ListOffsets | 3-8 | 1-11 | min: KafkaJS sends v3. max: v8 (max-timestamp and local-log-start lookups); v9 and later ask about tiered storage, which Heartwood does not have. |
| 3 | Metadata | 6-13 | 0-13 | min: KafkaJS sends v6. max: v13. |
| 10 | FindCoordinator | 2-6 | 0-6 | min: librdkafka sends v2. max: v6. Served ahead of the group APIs (M2) because librdkafka decides whether it may use LZ4 from the presence of this key; without it the client silently sent uncompressed batches. The answer is already true: this node is the coordinator of every group. |
| 18 | ApiVersions | 0-5 | 0-5 | all versions: clients fall back to low versions of this one request during negotiation (KIP-511). Captured: v2 to v5. |
| 19 | CreateTopics | 3-7 | 2-7 | min: KafkaJS sends v3. max: v7. |
| 20 | DeleteTopics | 1-6 | 1-6 | min: KafkaJS sends v1. max: v6, deletion by topic id implemented. |
| 22 | InitProducerId | 0-5 | 0-6 | placeholder range until captures are in |
| 32 | DescribeConfigs | 4-4 | 1-4 | v4 only: sent by kafka-topics --describe. Topic resources only. |
| 46 | ListPartitionReassignments | 0-0 | 0-0 | v0 only: sent by kafka-topics --describe. There are never reassignments in progress, so the answer is always empty. |
| 60 | DescribeCluster | 2-2 | 0-2 | v2 only: sent by the Java admin client. |
| 75 | DescribeTopicPartitions | 0-0 | 0-0 | v0 only: sent by kafka-topics --describe. |
