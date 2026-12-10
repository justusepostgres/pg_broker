---
title: Operations, Backup & Testing
description: Extension upgrades, pg_dump/pg_restore, and running the native test suite.
---

## Extension Upgrades

The default SQL version is `0.1.7` (upgrading incrementally from `0.1.0` to add retention indexes, indexed tail-fetch seeks, commit-time `NOTIFY` hints, bulk/binary read and write APIs, and retention no-op early exits without discarding data):

```sql
ALTER EXTENSION pg_broker UPDATE TO '0.1.7';
```

Deploy matching gateway, extension binary, and SQL artifacts together. Rolling upgrades across future incompatible schemas are not currently supported.

## Backup & Restore

Extension tables are registered for `pg_dump` data inclusion. Logical backup/restore (`pg_dump`/`pg_restore`) into a fresh cluster preserves topics, retained bounds, records, and independent consumer group offsets.

See [`docs/backup-restore.md`](https://github.com/justusepostgres/pg_broker/blob/main/docs/backup-restore.md) for verified restore procedures.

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

## Version Pins

| Component | Pin | Notes |
| --- | --- | --- |
| PostgreSQL | `17.5` (container) / `17.11` (native) | Docker checksum-verifies 17.5 source; native suite verified on 17.11. |
| Rust | `1.92.0` | Pinned in `rust-toolchain.toml`; always build with `--locked`. |
| `pgrx` | `0.16.1` | Exact Cargo dependency, `pg17` feature only. |
| Python clients | `kafka-python 2.0.2`, `confluent-kafka 2.6.1` | Pinned in `tests/requirements.lock` (Python 3.11). |
