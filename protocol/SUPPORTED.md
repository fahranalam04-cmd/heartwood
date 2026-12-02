# API keys and versions Heartwood serves

Generated from the handler table in `internal/core/apis.go` by `heartwood api-versions --markdown`. Do not edit.
This is exactly what the broker's ApiVersions response advertises; a test fails if the three ever differ.

| Key | API | Served versions | Kafka 4.4.0 defines | Where the range comes from |
|---:|---|---|---|---|
| 0 | Produce | 7-13 | 3-13 | min: KafkaJS sends v7. max: v13, topic ids implemented. Kafka itself advertises 0-13 while rejecting 0-2, a workaround for old librdkafka releases (KAFKA-18659); the librdkafka 2.16.0 in the matrix passes every cell against 7-13, so the workaround is not copied. |
| 1 | Fetch | 11-18 | 4-18 | min: KafkaJS sends v11. max: v18; the fields added after v13 concern follower replicas and tiered storage, which a consumer fetch does not use. |
| 2 | ListOffsets | 3-8 | 1-11 | min: KafkaJS sends v3. max: v8 (max-timestamp and local-log-start lookups); v9 and later ask about tiered storage, which Heartwood does not have. |
| 3 | Metadata | 6-13 | 0-13 | min: KafkaJS sends v6. max: v13. |
| 8 | OffsetCommit | 5-10 | 2-10 | min: KafkaJS sends v5. max: v10, commits by topic id implemented. The member-epoch semantics v9 added belong to the newer consumer protocol, which is not served; classic groups are unaffected. |
| 9 | OffsetFetch | 4-10 | 1-10 | min: KafkaJS sends v4. max: v10: several groups per request (v8) and topic ids (v10) implemented. |
| 10 | FindCoordinator | 2-6 | 0-6 | min: librdkafka and KafkaJS send v2. max: v6. Group coordinators only; librdkafka also decides whether it may use LZ4 from the presence of this key (docs/BUILD_NOTES.md, entry 3). |
| 11 | JoinGroup | 5-9 | 0-9 | min: librdkafka and KafkaJS send v5. max: v9. Static membership (group.instance.id) is carried but not given its special treatment: such a member is an ordinary member. |
| 12 | Heartbeat | 3-4 | 0-4 | min: librdkafka and KafkaJS send v3. max: v4. |
| 13 | LeaveGroup | 1-5 | 0-5 | min: librdkafka sends v1. max: v5. |
| 14 | SyncGroup | 3-5 | 0-5 | min: librdkafka and KafkaJS send v3. max: v5. |
| 15 | DescribeGroups | 6-6 | 0-6 | v6 only: sent by kafka-consumer-groups --describe. |
| 16 | ListGroups | 4-5 | 0-5 | v4-v5: the versions the Java admin client uses to list groups with their state and type. Not exercised by a matrix cell; covered by unit tests. |
| 18 | ApiVersions | 0-5 | 0-5 | all versions: clients fall back to low versions of this one request during negotiation (KIP-511). Captured: v2 to v5. |
| 19 | CreateTopics | 3-7 | 2-7 | min: KafkaJS sends v3. max: v7. |
| 20 | DeleteTopics | 1-6 | 1-6 | min: KafkaJS sends v1. max: v6, deletion by topic id implemented. |
| 22 | InitProducerId | 1-5 | 0-6 | min: KafkaJS sends v1. max: v5 (v6 is marked unstable upstream). Idempotent producers only: a transactional id is answered with UNSUPPORTED_VERSION. |
| 23 | OffsetForLeaderEpoch | 4-4 | 2-4 | v4 only: sent by the Java consumer to validate its position after a leader epoch change, which every restart of this broker is. |
| 32 | DescribeConfigs | 4-4 | 1-4 | v4 only: sent by kafka-topics --describe. Topic resources only. |
| 46 | ListPartitionReassignments | 0-0 | 0-0 | v0 only: sent by kafka-topics --describe. There are never reassignments in progress, so the answer is always empty. |
| 60 | DescribeCluster | 2-2 | 0-2 | v2 only: sent by the Java admin client. |
| 75 | DescribeTopicPartitions | 0-0 | 0-0 | v0 only: sent by kafka-topics --describe. |
