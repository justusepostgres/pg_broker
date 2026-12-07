# Expanded Linux runtime checks — completed

Packages `../spi-plan-runtime-errors-cached/` and
`../spi-plan-runtime-errors-default/` retain the earlier pinned Linux release
libraries, PostgreSQL image, gateway, Python image and dependency lock. Only
`tests/test_spi_plan_cache.py` differs from the previous test bundle. The added
SQL-error recovery case runs before and after database restart, for expected
counts of nine and six tests respectively.

Both launchers require completed collection and terminal success of the exact
reverse-order performance pair. The default-library check also requires the
cached-library runtime check to be verified. The runner still requires the host
workload lock and no running containers or Java processes. Both packages were executed after the reverse benchmark pair completed. Both
passed nine tests before restart and six afterward; offsets, library hashes and
durability settings were verified. The adjacent runtime directories contain the
collected logs and terminal invocation evidence.

Two preparation tests pass: bundle/source fidelity and rejecting an unfinished
benchmark before any network call or launch-intent mutation. Shell syntax checks
also pass. These are preparation checks, not Linux runtime results.

The aggregate result is `../spi-plan-error-runtime-verification.json`.
