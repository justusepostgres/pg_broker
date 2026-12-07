# Frozen matched-comparison deployment package

`../spi-plan-matched-deployment/` contains 51 reviewed source/configuration files
and a manifest. The deterministic 52-entry archive is
`.dev/spi-plan-matched-deployment.tar.gz` (repository root), SHA-256
`19b47f2ae5ddd6a371da5e95dc5f031f1d9340035260e7d3ac7264126ceb3f30`.

Only controller/cloud-controller.py, controller/compare.py,
controller/environment.py and server/oci-pair.sh differ from the frozen diagnostic
package. Every other byte, including clients, workload, SQL and sampler, is retained.
The manifest references the expanded nine/six-case Linux verification for both
existing extension builds. No binary or production default changed.

Two package tests pass: deterministic round-trip contents plus syntax/hash checks,
and rejection of an unreviewed working-source change. This is local preparation.
No package upload or matched Kafka run has occurred. A future launcher must
enforce the manifest preconditions, including complete collection of all three
diagnostic pairs, exact terminal predecessor services, idle-host/workload locks,
disk headroom, fresh labels/stores and all source/binary/configuration checks.
