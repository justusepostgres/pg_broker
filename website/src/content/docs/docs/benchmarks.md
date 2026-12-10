---
title: OpenMessaging Benchmarks
description: Fixed-load OpenMessaging Benchmark (OMB) and CloudNativePG HA measurements.
---

Measured using the unmodified upstream **OpenMessaging Benchmark (OMB)** Java Kafka `3.6.1` driver (`1` topic, `16` partitions, `1 KiB` payloads, `acks=all`, no compression/idempotence, `5 ms` linger, `256 KiB` batches) on an isolated OCI ARM64 host (`4` Ampere Altra CPUs, `24 GiB` RAM, RF=1, PostgreSQL 17.5 with `fsync`, `full_page_writes`, and `synchronous_commit` enabled).

## 75,000 msg/s Matched RF=1 Trials (Batched Produce)

Across three matched 75,000 msg/s RF=1 trials passing both restart checks:

| Trial | pg_broker End-to-End p99 | Apache Kafka 3.6.1 End-to-End p99 | Restart Checks |
| --- | ---: | ---: | --- |
| Trial 1 | **148 ms** | 188 ms | Passed |
| Trial 2 | **96 ms** | 206 ms | Passed |
| Trial 3 | **127 ms** | 220 ms | Passed |

## 10,000 msg/s Fixed-Load Progression (RF=1)

| System / Variant | Mean Published (msg/s) | Publish p99 | End-to-End p99 | Max Backlog |
| --- | ---: | ---: | ---: | ---: |
| **Apache Kafka 3.6.1** (`flush.messages=1`) | 10,007 | 9.21 ms | 10.00 ms | 46 |
| **pg_broker** (ext `0.1.5`, binary read/write) | 10,008 | 10.60 ms | 16.00 ms | 108 |
| pg_broker (ext `0.1.4`, binary fetch) | 10,006 | 24.51 ms | 30.00 ms | 189 |
| pg_broker (ext `0.1.2`, indexed + `NOTIFY`) | 10,007 | 42.45 ms | 60.00 ms | 268 |
| pg_broker (ext `0.1.1`, initial release) | 10,007 | 52.10 ms | 563.00 ms | 6,381 |

## CloudNativePG 3-Host HA Validation

On a 3-host CloudNativePG HA cluster (`ANY 1` synchronous replication, 2 OCPUs/host, Rust debug profile, `librdkafka 2.6.1`, `acks=all`, 4 partitions):

- **256-byte payloads (3 × 100k records):** median **4,077 produce records/s**, **~10,800 consume records/s**, ack p99 **~256 ms**.
- **Hard primary-VM power-off failover:** automatic CNPG promotion recovered acknowledged records and committed offsets in **105.82 s**.

## Caveats

These fixed-load RF=1 measurements show latency progression on single-host and dedicated-client testbeds; they do not establish maximum capacity, RF=3 replicated throughput parity, or horizontal scaling. Raw artifacts are preserved under [`benchmarks/omb/results/`](https://github.com/justusepostgres/pg_broker/tree/main/benchmarks/omb/results).
