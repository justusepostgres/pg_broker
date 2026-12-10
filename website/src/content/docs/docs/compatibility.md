---
title: Kafka Protocol Compatibility
description: Supported Kafka 0.11-era APIs, error mappings, and client compatibility scope.
---

`pg_broker` advertises a bounded Kafka 0.11-era API subset. Unsupported API keys/versions, compression codecs, transactions, or replica fetches are rejected explicitly rather than silently ignored.

## Supported APIs

| Key | API | Versions | Highlights |
| ---: | --- | --- | --- |
| 18 | `ApiVersions` | 0–3 | Exact capability list; flexible v3 negotiation with bounded tagged fields |
| 3 | `Metadata` | 0–4 | One logical broker/controller, explicit topics or listing, fixed partitions; auto-create disabled |
| 19 | `CreateTopics` | 0 | Explicit 1–128 partitions, RF=1; custom assignments/configs rejected |
| 20 | `DeleteTopics` | 0 | Transactional cascading removal of logs and committed offsets; subscribed groups rebalanced |
| 0 | `Produce` | 3 | Multiple uncompressed magic-2 batches per partition, validated CRC32C/framing, keys, nullable values, timestamps, headers; `acks` 0/1/all |
| 1 | `Fetch` | 4 | Offset fetch, high watermark, bounded long poll, read-uncommitted/read-committed (nontransactional) |
| 2 | `ListOffsets` | 1 | Earliest (`-2`), latest (`-1`), first record with timestamp >= requested timestamp |
| 10 | `FindCoordinator` | 0 | Shared classic-group coordinator at advertised endpoint |
| 11 | `JoinGroup` | 0–2 | Durable generations, dynamic members, consumer protocol with `range` assignor |
| 14 | `SyncGroup` | 0–1 | Client leader's eager `range` assignment, persisted atomically with exclusive ownership checks |
| 12 | `Heartbeat` | 0–1 | Durable membership, expiry, generation checks, and rebalance notification |
| 13 | `LeaveGroup` | 0–1 | Removes member and starts a fenced generation |
| 8 | `OffsetCommit` | 2 | Next offset + metadata; managed member/generation/ownership validation; up to 4,096 entries/request |
| 9 | `OffsetFetch` | 1 | Group-specific committed offset and metadata (`-1` if absent) |

## Out of Scope / Deferred

- Compression codecs, idempotent producers, Kafka transactions, and log compaction
- Kafka-side SASL/TLS and ACLs (use trusted network + verified PostgreSQL TLS)
- `ConsumerGroupHeartbeat`, cooperative/sticky assignment, static membership, wildcard subscriptions
- Partition expansion, quotas, and per-topic Kafka configuration APIs

See [`docs/compatibility.md`](https://github.com/justusepostgres/pg_broker/blob/main/docs/compatibility.md) in the repository for the complete error-code mapping table.
