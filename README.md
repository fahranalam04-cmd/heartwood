# Heartwood

A Kafka-compatible message broker written from scratch in Go, with a deterministic
event-driven core. Unmodified Kafka clients and Apache Kafka's own command-line tools are
the judge of whether it works.

**How this was built.** Heartwood was built by its owner directing AI coding agents; the
code was not typed by hand. What stands behind it is outside verification, not trust in
the author: every client test in the matrix must pass against real Apache Kafka before it
counts against Heartwood, the wire codec is generated from Apache Kafka's own message
definitions and checked against bytes captured from real clients, and the storage engine
is tested by cutting and corrupting its files.

**Status: under construction (milestone 1 of 5).** See `docs/DESIGN.md` for the full
architecture and `matrix/` for the client-compatibility matrix definition. This README is
replaced by the complete one, with results tables, in the final milestone.
