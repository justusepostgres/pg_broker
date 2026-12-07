# Linux cached-extension runtime verification

The pinned cached release library passed eight correctness tests on PostgreSQL
17.5 with SQL18 and the pinned query-reset gateway binary. Five append tests were
repeated successfully after a real PostgreSQL container restart. Committed
partition offsets, the loaded-library hash, and durable settings were checked
across that restart. This is correctness evidence, not performance evidence.

The tests cover record-set validation, multi-batch atomicity, grants and gateway
fallback, cached-plan rollback and transactional helper DDL, trigger reentry,
multi-partition rollback and lock order, and transaction-setting order. The test
client remains kafka-python 2.0.2, running in the recorded Python 3.11.14 image.
All database, gateway and client processes ran on the same cloud host; the test
PostgreSQL port was bound to host loopback only.

Earlier `spi-plan-runtime*` attempts retain setup failures: tunnel authentication,
WAN startup deadlines, host Python incompatibility, environment forwarding, and
a temporary-role access rule. They are not passing verification. The final test
fixture retains cleanup on failed gateway startup; production request deadlines
and Kafka client code were not changed.

The freshly built uncached control has a different hash from the historical
benchmark image. A controlled performance comparison must use both new builds
with otherwise identical settings, rather than attribute all differences from
the old image to caching. The same semantic tests are also run against the
uncached control: the opt-in test environment flag selects cases; it does not
enable a compiled Rust feature.
