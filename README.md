<p align="center">
  <img alt="pg_broker" src="assets/pg-broker-logo-dark.svg#gh-dark-mode-only" width="500">
  <img alt="pg_broker" src="assets/pg-broker-logo.svg#gh-light-mode-only" width="500">
</p>

<p align="center">
  <strong>A PostgreSQL-backed partitioned event log with a stateless Kafka TCP gateway.</strong><br>
  Durable topics, classic consumer groups, and transactional offsets backed by WAL-logged PostgreSQL tables—no separate broker cluster to operate.
</p>

<p align="center">
  <a href="https://justusepostgres.github.io/pg_broker/"><img alt="Docs" src="https://img.shields.io/badge/Docs-pg__broker-F04F47"></a>
  <a href="docs/compatibility.md"><img alt="Kafka 0.11 Subset" src="https://img.shields.io/badge/Protocol-Kafka%200.11%20Subset-11161F"></a>
  <a href="LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/License-Apache--2.0-yellow.svg"></a>
  <img alt="PostgreSQL 17" src="https://img.shields.io/badge/PostgreSQL-17-336791">
  <img alt="Rust + pgrx" src="https://img.shields.io/badge/Engine-Rust%20%2B%20pgrx-11161F">
</p>

<p align="center">
  <a href="https://github.com/justusepostgres">
    <img alt="justusepostgres" src="assets/justusepostgres/justusepostgres-avatar.svg" width="24">
  </a><br>
  <sub>A <a href="https://github.com/justusepostgres">justusepostgres</a> project</sub>
</p>

---

## Overview

`pg_broker` pairs a **Rust/pgrx PostgreSQL extension** with a separate **stateless Rust Kafka TCP gateway** to provide a partitioned, retained event log backed directly by PostgreSQL 17. Records are retained independently of consumption, consumer groups maintain independent committed offsets, and classic group members share partition assignments.

> [!NOTE]
> Verified compatibility targets are **`kafka-python` 2.0.2** and **`confluent-kafka` 2.6.1 (`librdkafka` 2.6.1)** on Python 3.11 using their ordinary producer, consumer, and admin APIs with automatic broker-version detection (plus Java Kafka `3.6.1` OpenMessaging Benchmark smoke coverage). See the [Kafka compatibility contract](docs/compatibility.md) for the supported API subset.

- **Authoritative PostgreSQL storage:** Topics, partition counters, magic-2 record batches, group generations, memberships, assignments, and committed offsets live in ordinary WAL-logged heap tables—no custom storage engine, custom WAL, or handwritten unsafe Rust.
- **Stateless horizontal gateways:** Gateways hold no recovery-critical local state and no in-memory partition ownership. Multiple gateways represent one logical broker/coordinator (`id = 1`) behind a shared TCP endpoint for transparent failover.
- **Transactional offset allocation & snapshot reads:** Appends lock per-partition `next_offset` rows with `SELECT ... FOR UPDATE` and commit with `synchronous_commit = on` before acknowledging. Fetches read bounds and batches inside a single short `REPEATABLE READ` snapshot with PostgreSQL `NOTIFY` wakeups and a 25 ms polling fallback.
- **Classic consumer groups & fencing:** Supports `JoinGroup`, leader-computed `range` assignments, `SyncGroup`, `Heartbeat`, `LeaveGroup`, durable generation fencing, expiry-driven rebalances, and unmanaged/manual offset commits.
- **Transactional Outbox Pattern (built-in):** Write domain tables and `broker.outbox` in the same PostgreSQL transaction—`pg-broker-gateway` wakes on `LISTEN pg_broker_outbox`, batches rows into Kafka magic-2 record batches, appends to `broker.batches`, and atomically deletes processed outbox rows in one transaction (zero dual-write gap, no Debezium). Or call `public.broker_publish(...)` for immediate zero-lag inline transactional publishing.
- **Native backup, replication & CloudNativePG:** Extension tables are registered for `pg_dump`/`pg_restore`, streaming replication, and CloudNativePG failover with certificate-verified PostgreSQL TLS.

---

## Architecture

```mermaid
flowchart LR
    Clients["Kafka Clients<br/>(kafka-python / librdkafka / Java 3.6.1)"]

    subgraph Gateways["Stateless Rust TCP Gateways (Logical Broker ID 1)"]
        GW["pg-broker-gateway<br/>Wire Protocol · Fetch Long Poll · Group Orchestration"]
    end

    subgraph PG["PostgreSQL 17 + pg_broker Extension (pgrx)"]
        API["Extension Entry Points<br/>broker_call · broker_fetch_binary · broker_append_bytes"]
        Tables[("WAL-Logged Tables<br/>Topics · Partitions · Batches · Groups · Offsets")]
        Notify["LISTEN / NOTIFY Wakeups"]
        WAL[("WAL & Streaming Replication")]
    end

    Clients <-->|"Kafka TCP :9092"| GW
    GW <-->|"Pooled TLS SQL (Short Tx)"| API
    API <--> Tables
    Tables --> Notify
    Notify -.->|"Partition Hints"| GW
    Tables --> WAL
```

The workspace is split into focused Rust crates:

- **`crates/protocol`**: Bounded Kafka wire primitives and magic-2 record-batch validation (CRC32C, record framing, headers, key/value nullability, timestamps).
- **`crates/extension`**: `pgrx` extension entry point, storage-boundary batch validation, and versioned SQL owning topics, partition counters, batches, group state, membership, assignments, and offsets.
- **`crates/gateway`**: TCP server, Kafka API translation, metadata, capability negotiation, fetch long polling, retention sweep scheduling, and classic-group coordination orchestration.
- **`crates/cluster`** *(experimental)*: Isolated opt-in storage/raft-adapter components for future distributed storage work (not used by the default gateway path; see [distributed storage status](docs/distributed-storage.md)).

### Offsets, Visibility & Acknowledgment

- Each partition owns a durable `next_offset` row locked via `SELECT ... FOR UPDATE`. Appends validate all batches, insert a contiguous offset range, and advance the counter in the same transaction (no sequences). Rollback restores both rows and counters.
- Both `acks=1` and `acks=all` acknowledge only after PostgreSQL commits with `synchronous_commit = on` (durability follows PostgreSQL's configured synchronous replication, WAL, and storage). `acks=0` runs the same write path without sending a response.
- Fetches share a single `REPEATABLE READ` snapshot and byte budget across up to 4,096 requested partitions. Transactions close before long-poll waits or network writes.
- Committed appends emit a PostgreSQL `NOTIFY` hint (topic + partition) on a bounded 1,024-event channel to wake waiting fetches, with a 25 ms polling fallback.
- Delivery semantics are **at-least-once** while records remain retained. A lost response after commit is ambiguous and retries can duplicate records; consumers should process before committing the **next** offset and keep side effects idempotent.

### Classic Consumer Groups & Coordinator Recovery

- Groups transition through `empty → joining → completing → stable`, serialized on the database group row—no gateway lease to expire or compete over.
- Rebalances durably increment the generation and clear assignments; a deterministic leader computes standard `range` assignments and `SyncGroup` persists them atomically with exclusive partition ownership checks.
- Expiry is evaluated under the group lock on subsequent group operations (session timeouts: 3–300 s; rejoin deadlines capped at 5 minutes). Unmanaged commits (`generation = -1`, empty member ID) are accepted only when no active managed members exist.

### Retention

- Default retention is **7 days** from **broker append time** (not producer timestamps). Gateways run an idempotent sweep every 30 seconds removing up to 4,096 expired prefix batches per transaction under the partition lock and advancing `earliest` (inclusive; `latest`/high watermark is exclusive).
- Retention is batch-granular and prefix-only (backward clock jumps cannot create holes). Offset commits never pin records, and retention never resets committed offsets.

---

## Performance

Measured using the unmodified upstream **OpenMessaging Benchmark (OMB)** Java Kafka `3.6.1` driver (`1` topic, `16` partitions, `1 KiB` payloads, `acks=all`, no compression/idempotence, `5 ms` linger, `256 KiB` batches) on an isolated OCI ARM64 host (`4` Ampere Altra CPUs, `24 GiB` RAM, RF=1, PostgreSQL 17.5 with `fsync`, `full_page_writes`, and `synchronous_commit` enabled):

### 10,000 msg/s Fixed-Load Progression (RF=1)

| System / Variant | Mean Published (msg/s) | Publish p99 | End-to-End p99 | Max Backlog |
| --- | ---: | ---: | ---: | ---: |
| **Apache Kafka 3.6.1** (`flush.messages=1`) | 10,007 | 9.21 ms | 10.00 ms | 46 |
| **pg_broker** (ext `0.1.5`, binary read/write) | 10,008 | 10.60 ms | 16.00 ms | 108 |
| pg_broker (ext `0.1.4`, binary fetch) | 10,006 | 24.51 ms | 30.00 ms | 189 |
| pg_broker (ext `0.1.2`, indexed + `NOTIFY`) | 10,007 | 42.45 ms | 60.00 ms | 268 |
| pg_broker (ext `0.1.1`, initial release) | 10,007 | 52.10 ms | 563.00 ms | 6,381 |

### 75,000 msg/s Matched RF=1 Trials (Batched Produce)

Across three matched 75,000 msg/s RF=1 trials passing both restart checks, `pg_broker` vs. Kafka measured end-to-end p99 latencies of **148 vs. 188 ms**, **96 vs. 206 ms**, and **127 vs. 220 ms**.

<details>
<summary><strong>Benchmark methodology, HA measurements &amp; caveats</strong></summary>

- These RF=1 results measure fixed-load progress on single-host and dedicated-client testbeds; they do not establish maximum capacity, RF=3 replicated throughput parity, or horizontal scaling.
- On a 3-host CloudNativePG HA cluster (`ANY 1` synchronous replication, 2 OCPUs/host, Rust debug profile, `librdkafka 2.6.1`, `acks=all`, 4 partitions), bounded 256-byte workloads achieved a median of **4,077 produce records/s** and **~10,800 consume records/s** (p99 ~256 ms), alongside a verified hard primary-VM power-off failover recovering in **105.82 s**.
- Artifacts: [OMB harness](benchmarks/omb/README.md) · [2026-11-02 raw results & analysis](benchmarks/omb/results/2026-11-02/README.md) · [Multi-host HA & recovery validation](docs/production-validation.md) · [Verification record](docs/verification.md) · [Benchmark runner](benchmarks/README.md)

</details>

---

## Quick Start

### 1. Build, Install & Start Locally

Requires Rust (pinned in `rust-toolchain.toml`, `1.92.0`), PostgreSQL 17 with server headers, a C compiler/`libclang`, and Python 3.11 (`cargo-pgrx` is not required):

```sh
# Point to your PostgreSQL 17 pg_config (example: macOS Homebrew)
export PG_CONFIG=/opt/homebrew/opt/postgresql@17/bin/pg_config

scripts/dev.sh build
scripts/install-extension.sh   # installs only pg_broker files into PostgreSQL directories
scripts/dev.sh init            # disposable cluster in .dev/pgdata on 127.0.0.1:55432

python3.11 -m venv .venv
.venv/bin/pip install -r tests/requirements.lock

scripts/dev.sh gateway         # foreground Kafka TCP gateway on 127.0.0.1:9092
```

### 2. Produce & Consume with a Standard Kafka Client

In another terminal, run the bundled [`examples/client.py`](examples/client.py) (or connect any `kafka-python 2.0.2` / `confluent-kafka 2.6.1` client without version overrides):

```sh
.venv/bin/python examples/client.py
```

```python
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

admin = KafkaAdminClient(bootstrap_servers="127.0.0.1:9092")
admin.create_topics([NewTopic("events", num_partitions=2, replication_factor=1)])
admin.close()

producer = KafkaProducer(bootstrap_servers="127.0.0.1:9092", acks="all")
producer.send(
    "events",
    partition=0,
    key=b"order-42",
    value=b"created",
    headers=[("source", b"example")],
).get(timeout=10)
producer.close()

consumer = KafkaConsumer(
    "events",
    bootstrap_servers="127.0.0.1:9092",
    group_id="example-reader",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
)
for record in consumer:
    print(record.topic, record.partition, record.offset, record.key, record.value, record.headers)
    consumer.commit()
    break
consumer.close()
```

Restart the gateway and run again—the same consumer group resumes from its committed offset. Stop the local cluster with `scripts/dev.sh stop`.

### 3. Transactional Outbox Pattern

Write domain tables and events atomically in one PostgreSQL transaction—no Debezium or external relay required:

```sql
-- Option A: Outbox table + automatic gateway relay (zero partition lock contention + auto-batching)
BEGIN;
INSERT INTO public.orders (id, customer_id, total) VALUES (42, 7, 199.00);
INSERT INTO broker.outbox (topic, key, value, headers)
VALUES (
    'events',
    'order-42'::bytea,
    '{"event":"created","order_id":42}'::bytea,
    '{"source":"checkout"}'::jsonb
);
COMMIT;
-- pg-broker-gateway wakes via LISTEN pg_broker_outbox, batches rows per (topic, partition),
-- appends to broker.batches, and deletes the relayed outbox rows in ONE atomic transaction.
```

Or publish inline inside your transaction for zero relay lag:

```sql
-- Option B: Direct transactional publish (immediate visibility on COMMIT, rolls back on ABORT)
BEGIN;
INSERT INTO public.orders (id, customer_id, total) VALUES (43, 7, 49.00);
SELECT public.broker_publish(
    topic   => 'events',
    key     => 'order-43'::bytea,
    value   => '{"event":"created","order_id":43}'::bytea,
    headers => '{"source":"checkout"}'::jsonb
);
COMMIT;
```

### 4. Configure Topic Retention (Optional)

Update per-topic retention directly in PostgreSQL (in milliseconds):

```sql
UPDATE broker.topics SET retention_ms = 3600000 WHERE name = 'events';
```

---

## Installation & Deployment

### CloudNativePG (Kubernetes HA)

The `Dockerfile` provides separate `cnpg` (PostgreSQL 17.5 + `pg_broker`) and `gateway` targets. Gateways connect to PostgreSQL over certificate- and hostname-verified TLS and advertise a shared Kubernetes `Service` endpoint.

- Live verification passed on 3 CNPG database instances (`ANY 1` synchronous replication) + 2 gateways across gateway restarts, database switchover, synchronous-standby fencing, hard primary-host power loss, and separate-cluster restore.
- See the [CNPG deployment guide](deploy/cnpg/README.md), [multi-host HA overlay](deploy/cnpg-ha/README.md), and [verification record](docs/verification.md).

### Docker Compose (Local Development)

```sh
docker compose up --build
BOOTSTRAP_SERVERS=127.0.0.1:9092 .venv/bin/python examples/client.py
docker compose restart gateway
```

> [!IMPORTANT]
> Update `POSTGRES_PASSWORD` in `compose.yaml` before exposing PostgreSQL outside loopback. Kafka-side authentication and TLS are not implemented—keep the Kafka gateway endpoint on a trusted network.

### Restricted Database Service Account

For least-privilege gateway access, grant `CONNECT` on the database and `EXECUTE` on the security-definer entry points (tables and internal functions are revoked from `PUBLIC`):

```sql
GRANT EXECUTE ON FUNCTION public.broker_call(jsonb) TO broker_app;
GRANT EXECUTE ON FUNCTION public.broker_fetch_many(jsonb) TO broker_app;
GRANT EXECUTE ON FUNCTION public.broker_fetch_binary(jsonb) TO broker_app;
GRANT EXECUTE ON FUNCTION public.broker_append_bytes(text, integer, bytea) TO broker_app;
GRANT EXECUTE ON FUNCTION public.broker_outbox_relay(integer) TO broker_app;
-- For application roles producing from SQL transactions:
GRANT EXECUTE ON FUNCTION public.broker_outbox_enqueue(text, bytea, bytea, jsonb, integer) TO app_role;
GRANT EXECUTE ON FUNCTION public.broker_publish(text, bytea, bytea, jsonb, integer) TO app_role;
```

Older roles without newer grants fall back automatically to compatible paths; restart gateways after adding grants to activate the faster binary read/write paths.

---

## Configuration

### Gateway Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `DATABASE_URL` | *(local dev DSN)* | PostgreSQL connection string (libpq/tokio-postgres format). |
| `PGHOST` / `PGPORT` / `PGUSER` / `PGPASSWORD` / `PGDATABASE` | *(unset)* | Alternative discrete PostgreSQL connection parameters when `DATABASE_URL` is unset (`PGPORT` defaults to `5432`). |
| `PGSSLROOTCERT` | *(unset)* | Path to PEM CA certificate bundle enabling verified PostgreSQL TLS. |
| `LISTEN_ADDR` | `127.0.0.1:9092` | TCP bind address for the Kafka listener (may differ per gateway process). |
| `ADVERTISED_HOST` | `127.0.0.1` | Shared host advertised in `Metadata` and `FindCoordinator` responses. |
| `ADVERTISED_PORT` | `9092` | Shared port advertised to Kafka clients. |
| `HEALTH_ADDR` | *(unset)* | Optional HTTP address serving `/health` and `/ready` probes. |
| `PG_BROKER_OUTBOX_RELAY` | `1` | Set to `0` to disable the gateway's automatic outbox relay loop. |
| `OUTBOX_POLL_MS` | `100` | Fallback outbox poll interval in ms (`10`–`60000`) when `LISTEN pg_broker_outbox` is idle. |
| `OUTBOX_BATCH_SIZE` | `500` | Max outbox rows claimed per atomic relay transaction (`1`–`4096`). |
| `PG_BROKER_TRACE_RETENTION` | *(unset)* | Set to `1` to emit retention sweep diagnostic traces. |

---

## Kafka Protocol Compatibility

`pg_broker` advertises a bounded Kafka 0.11-era API subset. Unsupported API keys/versions, compression codecs, transactions, or replica fetches are rejected explicitly rather than silently ignored.

| Area | Supported APIs (Versions) | Highlights |
| --- | --- | --- |
| **Discovery & Admin** | `ApiVersions` (0–3), `Metadata` (0–4), `CreateTopics` (0), `DeleteTopics` (0) | Flexible `ApiVersions` v3 negotiation, explicit topic creation (1–128 partitions, RF=1), transactional cascading deletes |
| **Produce & Fetch** | `Produce` (3), `Fetch` (4), `ListOffsets` (1) | Uncompressed magic-2 batches with CRC32C validation, keys, nullable values, timestamps, headers; `acks` 0/1/all; bounded long poll; earliest (`-2`), latest (`-1`), and timestamp lookup |
| **Consumer Groups** | `FindCoordinator` (0), `JoinGroup` (0–2), `SyncGroup` (0–1), `Heartbeat` (0–1), `LeaveGroup` (0–1) | Durable generations, dynamic membership, eager `range` assignor, exclusive partition ownership checks |
| **Offsets** | `OffsetCommit` (2), `OffsetFetch` (1) | Managed member/generation/ownership validation, unmanaged commits when no active managed members exist (up to 4,096 entries/request) |

See the full [Kafka compatibility contract](docs/compatibility.md) for exact error-code mappings and protocol behavior.

---

## Bounds & Limitations

- **Connections & timeouts:** 128 TCP connections per gateway; 16 pooled database connections + 1 dedicated `NOTIFY` listener (3 s pool wait); 10 s partial-frame/write timeout; 60 s idle timeout; 3 s SQL statement timeout; 2 s lock timeout; 10 s total gateway transaction deadline (including a 5 s `COMMIT` confirmation limit that discards unconfirmed physical connections).
- **Frame & capacity limits:** 8 MiB max request/response frame; 1 MiB max partition record set and batch; 10,000 records/batch; 1,024 headers/record; 4 MiB fetch cap (with Kafka's first-batch progress exception); 5 s max long poll; 128 topics max (1–128 fixed partitions each); 128 members/group (16 KiB metadata/member).
- **Protocol scope:** Uncompressed magic-2/`CreateTime` batches only, plaintext Kafka TCP, replication factor 1, classic eager `range` groups, explicit topic creation.
- **Deferred features:** Idempotent producers, Kafka transactions, log compaction, compression, Kafka ACLs, SASL/TLS on the Kafka port, cooperative/sticky assignment, static membership, `ConsumerGroupHeartbeat`, wildcard subscriptions, partition expansion, quotas, and per-topic Kafka config APIs.
- **Scaling & fencing:** PostgreSQL is the scaling and failure domain. Kafka `Fetch` v4 carries no group credentials, so fencing protects group transitions and commits rather than already-fetched records—rebalances can cause duplicate application processing.

<details>
<summary><strong>Version pins &amp; experimental opt-in SQL versions (0.1.8–0.1.20)</strong></summary>

| Component | Pin | Notes |
| --- | --- | --- |
| PostgreSQL | `17.5` (container) / `17.11` (native) | Docker checksum-verifies 17.5 source; native suite verified on 17.11. |
| Rust | `1.92.0` | Pinned in `rust-toolchain.toml`; always build with `--locked`. |
| `pgrx` | `0.16.1` | Exact Cargo dependency, `pg17` feature only. |
| Python clients | `kafka-python 2.0.2`, `confluent-kafka 2.6.1` | Pinned in `tests/requirements.lock` (Python 3.11). |

The default installed SQL version is **`0.1.7`**. Packaging also ships experimental opt-in SQL upgrades (`0.1.8` through `0.1.20`) exploring immutable topic UUIDs, durable OpenRaft vote/journal/snapshot adapters, partition write ownership fencing, bulk offset commits (`0.1.17`), and trigger lock optimizations (`0.1.18`). These experimental paths are not enabled by default on the benchmark gateway; see [distributed storage status](docs/distributed-storage.md) and [verification](docs/verification.md).

</details>

---

## Upgrading, Backup & Recovery

### Extension Upgrades

The default SQL version is `0.1.7` (upgrading incrementally from `0.1.0` to add retention indexes, indexed tail-fetch seeks, commit-time `NOTIFY` hints, bulk/binary read and write APIs, and retention no-op early exits without discarding data):

```sql
ALTER EXTENSION pg_broker UPDATE TO '0.1.7';
```

Deploy matching gateway, extension binary, and SQL artifacts together. Rolling upgrades across future incompatible schemas are not currently supported.

### Backup & Restore

Extension tables are registered for `pg_dump` data inclusion. Logical backup/restore (`pg_dump`/`pg_restore`) into a fresh cluster preserves topics, retained bounds, records, and independent consumer group offsets. See the [backup & recovery guide](docs/backup-restore.md).

---

## Development & Testing

```sh
# Unit tests, integration suite, and strict lint
scripts/dev.sh test
PGRX_PG_CONFIG_PATH="$PG_CONFIG" cargo clippy --workspace --locked -- -D warnings

# Full pytest suite including PostgreSQL immediate crash/WAL recovery (disposable local cluster only)
PG_BROKER_TEST_PGDATA="$PWD/.dev/pgdata" \
PG_BROKER_TEST_PG_CTL="$("$PG_CONFIG" --bindir)/pg_ctl" \
.venv/bin/pytest -q tests
```

- **Reference docs:** [Compatibility](docs/compatibility.md) · [Verification](docs/verification.md) · [Production Validation](docs/production-validation.md) · [Backup & Restore](docs/backup-restore.md) · [Distributed Storage](docs/distributed-storage.md) · [CNPG](deploy/cnpg/README.md) · [CNPG HA](deploy/cnpg-ha/README.md) · [Benchmarks](benchmarks/README.md)

---

## License

`pg_broker` is licensed under the [Apache License 2.0](LICENSE).
