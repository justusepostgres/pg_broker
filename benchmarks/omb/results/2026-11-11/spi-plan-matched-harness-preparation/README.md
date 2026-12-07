# Matched extension-candidate harness — local preparation only

The controller and runner can now use either verified append-plan library in an
explicit SQL18 candidate pair against Kafka. The existing timed broker-only mode
remains available. Matched mode requires an explicit gateway/runner digest and
separate load generator, rejects timing/commit-delay/WAL-method mixtures, and
runs both systems. The runner still supplies the selected library through a
read-only mount and checks it after restart.

The controller checks the expected library before and after restart in both
modes. Matched comparison passes the expected extension hash to the environment
verifier; marked extension candidates cannot be verified without this explicit
contract. CLI collection accepts --expected-extension-sha256 alongside explicit
SQL18/gateway expectations and --verify-environment. The verifier checks restart
durability, and normal comparison preserves all rates, delays, tails and errors.

142 harness tests pass, including actual shell-prefix tests for both run orders,
controller tests for both client handoffs and wrong library rejection, and
environment tests for missing/mismatched extension or restart evidence. Six
diagnostic preparation tests pass and the completed two-pair diagnostic report
is unchanged. Shell syntax and diff checks pass.

This package has not been deployed or benchmarked. The active third diagnostic
pair retains its frozen old runner/controller. No client, workload, release
library or production default changed. A matched run remains a fixed RF1
comparison, not proof of sustainable capacity, repeatability or RF3 scaling.
