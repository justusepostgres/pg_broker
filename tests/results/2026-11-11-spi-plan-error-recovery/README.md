# Cached-plan SQL-error recovery

Both previously verified native libraries pass nine focused SQL18 tests. The added
case warms the SPI cache, injects an AFTER INSERT exception inside a transaction,
rolls back and successfully appends on the same PostgreSQL backend. Three repeated
failures preserve offsets. Existing append, multi-partition rollback, canonical
lock ordering and durability-setting cases also pass.

The cached and uncached libraries match the earlier native build hashes. Extension
source and Cargo.lock are unchanged. PostgreSQL uses fsync, full_page_writes and
synchronous_commit; the disposable local clusters were stopped and removed by the
harness. The first restricted initdb attempt failed before tests; run.log retains
that failure. verified-run.log and default-run.log are the successful runs.

This is native local correctness evidence, not Linux verification of this new case,
a leak test, a performance comparison, or a production-default change. The cloud
benchmark and its frozen eight-case Linux runtime evidence were not modified.
