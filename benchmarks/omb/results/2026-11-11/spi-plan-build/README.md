# Isolated append-plan-cache build

This package builds cached and uncached extension libraries from the same frozen
source, dependency lockfile, Rust 1.92.0 builder and PostgreSQL 17.5 installation.
The only source changes relative to the query-reset baseline are the three files
listed in `source-delta.json`. SQL and protocol sources are unchanged.

The build uses the existing pinned OCI builder image with networking disabled,
under the benchmark host's exclusive workload lock. Neither library is installed
into the benchmark image. `launch.json` records the original service invocation;
`collect.py` accepts only its successful terminal status and verifies both library
hashes before retaining them. Never replay `launch.py` after an observation error.

Prior local correctness evidence is in
`tests/results/2026-11-10-spi-plan-verified/`. It covers rollback, helper-function
DDL and trigger reentry. Local debug-build timings are not cloud performance
proof. Before a cloud benchmark, validate these release libraries against
PostgreSQL 17.5 with SQL18, including multi-partition rollback and transaction
settings, and verify the selected library after a database restart. Keep
`fdatasync`, durability settings, the gateway binary and client workload unchanged.

No Kafka parity, capacity, or performance improvement is established here.
