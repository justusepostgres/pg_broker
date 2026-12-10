---
title: Architecture & Durability
description: How pg_broker maps Kafka topics, offsets, fetches, consumer groups, and retention onto PostgreSQL 17.
---

`pg_broker` separates wire-protocol handling from durable storage across four workspace crates:

- **`crates/protocol`** — Bounded Kafka wire primitives and magic-2 record-batch validation (CRC32C, record framing, headers, key/value nullability, timestamps).
- **`crates/extension`** — `pgrx` extension entry point, storage-boundary batch validation, and versioned SQL owning topics, partition counters, batches, group state, membership, assignments, and offsets.
- **`crates/gateway`** — TCP server, Kafka API translation, metadata, capability negotiation, fetch long polling, retention sweep scheduling, and classic-group coordination orchestration.
- **`crates/cluster`** *(experimental)* — Isolated opt-in storage/OpenRaft adapter components not enabled on the default gateway path.

## Offsets, Visibility & Acknowledgment

- Each partition owns a durable `next_offset` row locked via `SELECT ... FOR UPDATE`. Appends validate all batches, insert a contiguous offset range, and advance the counter in the same transaction (no sequences). Rollback restores both rows and counters.
- Both `acks=1` and `acks=all` acknowledge only after PostgreSQL commits with `synchronous_commit = on`. Durability follows PostgreSQL's configured synchronous replication, WAL, and storage. `acks=0` runs the same write path without sending a response.
- Fetches share a single `REPEATABLE READ` snapshot and byte budget across up to 4,096 requested partitions. Transactions close before long-poll waits or network writes.
- Committed appends emit a PostgreSQL `NOTIFY` hint (topic + partition) on a bounded 1,024-event channel to wake waiting fetches, with a 25 ms polling fallback.
- Delivery semantics are **at-least-once** while records remain retained. A lost response after commit is ambiguous and retries can duplicate records; consumers should process before committing the **next** offset and keep external side effects duplicate-tolerant.

## Classic Consumer Groups & Coordinator Recovery

- All gateways represent one logical broker/coordinator (`id = 1`) behind a shared advertised TCP endpoint.
- Groups transition through `empty → joining → completing → stable`, serialized on the database group row—no gateway lease to expire or compete over.
- Rebalances durably increment the generation and clear assignments; a deterministic leader computes standard `range` assignments and `SyncGroup` persists them atomically with exclusive partition ownership checks.
- Expiry is evaluated under the group lock on subsequent group operations (session timeouts: 3–300 s; rejoin deadlines capped at 5 minutes). Unmanaged commits (`generation = -1`, empty member ID) are accepted only when no active managed members exist.

## Retention

- Default retention is **7 days** measured from **broker append time** (not producer timestamps).
- Gateways run an idempotent sweep every 30 seconds removing up to 4,096 expired prefix batches per transaction under the partition lock and advancing `earliest` (inclusive; `latest`/high watermark is exclusive).
- Retention is batch-granular and prefix-only (backward clock jumps cannot create holes). Offset commits never pin records, and retention never resets committed offsets.
