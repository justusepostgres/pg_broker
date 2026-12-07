# Matched cached/Kafka launch — prepared only

`deploy.py` prepares one fresh `018-spiplan-kafka85k-1` comparison, Kafka first,
using the frozen matched deployment bundle. It requires the last diagnostic
marker to be collected, validates all three full diagnostic pairs (six distinct
non-overlapping stores with consistent contracts), rejects diagnostic publish
errors, checks exact terminal predecessor and expanded-runtime invocations, and
then performs disk/idle-host/bundle checks before recording launch intent.
Installation takes the existing host workload locks. Observation failures never
replay a launch, and an existing intent blocks reuse. This launcher has not run.

`collect.py PAIR_INVOCATION_ID` observes only the supplied exact invocation and
collects terminal-success evidence without overwriting a previous result. It
requires both full 15-minute measurements, Kafka-first order, absent diagnostic
instrumentation, frozen runner/client/driver/workload/SQL/revision/Java evidence,
and the selected cached library before and after restart. Environment validation
checks resource/storage contracts, both client handoffs and restart durability.

Five preparation tests pass. The collector fixture is synthetic: a temporary
copy of a historical pair receives the proposed runner/wrappers/library markers
for verifier testing only. No historical result is changed or relabeled as a
cached benchmark. Negative tests reject wrong restart library, client/driver/
workload/order drift and instrumentation. Pending diagnostics prevent network
calls or launch-intent mutation. Source digests are in source-hashes.json.

Before execution, review the third diagnostic result and disk headroom. This is
not a matched performance result or an approval to enable caching by default.

`python3 benchmarks/omb/results/2026-11-11/spi-plan-matched-launch-preparation/run.py`
is the one-command workflow from the repository root. It verifies the reviewed
launcher/collector hashes, launches once, records the observed pair invocation,
collects that exact invocation and verifies controller terminal success. A new
workflow test forces the observation deadline to expire and checks that the
launcher ran exactly once and no collection/marker update occurred. Another
rejects an unreviewed launcher before execution. No workflow launch has occurred.
