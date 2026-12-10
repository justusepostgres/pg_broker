---
title: Overview
description: PostgreSQL-backed partitioned event log with a stateless Rust Kafka TCP gateway.
---

`pg_broker` pairs a **Rust/`pgrx` PostgreSQL extension** with a separate **stateless Rust Kafka TCP gateway** to provide a partitioned, retained event log backed directly by PostgreSQL 17. Records are retained independently of consumption, consumer groups maintain independent committed offsets, and classic group members share partition assignments.

## Core Capabilities

- **Authoritative PostgreSQL storage** — Topics, partition counters, magic-2 record batches, consumer group generations, memberships, assignments, and committed offsets live in ordinary WAL-logged heap tables—no custom storage engine, custom WAL, or handwritten unsafe Rust.
- **Stateless horizontal gateways** — Gateways hold no recovery-critical local state and no in-memory partition ownership. Multiple gateways represent one logical broker/coordinator (`id = 1`) behind a shared TCP endpoint for transparent failover.
- **Transactional offset allocation & snapshot reads** — Appends lock per-partition `next_offset` rows with `SELECT ... FOR UPDATE` and commit with `synchronous_commit = on` before acknowledging. Fetches read bounds and batches inside a single short `REPEATABLE READ` snapshot with PostgreSQL `NOTIFY` wakeups and a 25 ms polling fallback.
- **Classic consumer groups & fencing** — Supports `JoinGroup`, leader-computed `range` assignments, `SyncGroup`, `Heartbeat`, `LeaveGroup`, durable generation fencing, expiry-driven rebalances, and unmanaged/manual offset commits.
- **Native backup, replication & CloudNativePG** — Extension tables are registered for `pg_dump`/`pg_restore`, streaming replication, and CloudNativePG failover with certificate-verified PostgreSQL TLS.

## Verified Client Targets

Verified compatibility targets are **`kafka-python` 2.0.2** and **`confluent-kafka` 2.6.1 (`librdkafka` 2.6.1)** on Python 3.11 using their ordinary producer, consumer, and admin APIs with automatic broker-version detection, plus Java Kafka `3.6.1` OpenMessaging Benchmark smoke coverage.

See [Kafka Protocol Compatibility](../compatibility/) for the exact supported API subset and error-code mappings.
