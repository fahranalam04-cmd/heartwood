# Heartwood's own message definitions

These files use the same definition language as Apache Kafka's protocol messages
(`../definitions/README.upstream.md`) and go through the same generator (`cmd/kgen`), so
Heartwood's internal formats get versioning, tagged fields and the round-trip property
tests without any hand-written codec. They are Heartwood's own work (MIT), not Kafka's.

They are not part of the Kafka wire protocol and never leave the cluster: they are what
the broker writes into its metadata log (and, in later milestones, its group and
replication messages).
