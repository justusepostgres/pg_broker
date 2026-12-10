---
title: Configuration
description: Gateway environment variables, retention SQL, and operational bounds.
---

## Gateway Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `DATABASE_URL` | *(local dev DSN)* | PostgreSQL connection string (`libpq`/`tokio-postgres` format). |
| `PGHOST` / `PGPORT` / `PGUSER` / `PGPASSWORD` / `PGDATABASE` | *(unset)* | Alternative discrete PostgreSQL connection parameters when `DATABASE_URL` is unset (`PGPORT` defaults to `5432`). |
| `PGSSLROOTCERT` | *(unset)* | Path to PEM CA certificate bundle enabling verified PostgreSQL TLS. |
| `LISTEN_ADDR` | `127.0.0.1:9092` | TCP bind address for the Kafka listener (may differ per gateway process). |
| `ADVERTISED_HOST` | `127.0.0.1` | Shared host advertised in `Metadata` and `FindCoordinator` responses. |
| `ADVERTISED_PORT` | `9092` | Shared port advertised to Kafka clients. |
| `HEALTH_ADDR` | *(unset)* | Optional HTTP address serving `/health` and `/ready` probes. |
| `PG_BROKER_TRACE_RETENTION` | *(unset)* | Set to `1` to emit retention sweep diagnostic traces. |

## Topic Retention

Adjust per-topic retention in milliseconds directly in PostgreSQL:

```sql
UPDATE broker.topics SET retention_ms = 3600000 WHERE name = 'events';
```

Missing, `NULL`, and negative retention durations are rejected.

## Operational Bounds

- **Connections & timeouts:** 128 TCP connections per gateway; 16 pooled database connections + 1 dedicated `NOTIFY` listener (3 s pool wait); 10 s partial-frame/write timeout; 60 s idle timeout; 3 s SQL statement timeout; 2 s lock timeout; 10 s total gateway transaction deadline (including a 5 s `COMMIT` confirmation limit that discards unconfirmed physical connections).
- **Frame & capacity limits:** 8 MiB max request/response frame; 1 MiB max partition record set and batch; 10,000 records/batch; 1,024 headers/record; 4 MiB fetch cap (with Kafka's first-batch progress exception); 5 s max long poll; 128 topics max (1–128 fixed partitions each); 128 members/group (16 KiB metadata/member).
