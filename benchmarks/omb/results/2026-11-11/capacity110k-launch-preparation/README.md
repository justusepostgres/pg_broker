# 110k ceiling probe — prepared, not launched

The six 85k diagnostics are testing a small optimization, but cannot locate
Kafka's sustainable maximum. This next fresh Kafka-first pair offers 110,000
records/sec to both systems for the full 15 minutes. The broker uses the rebuilt
**default, uncached** library. Previous broker overload at 100k is retained;
this probe is expected to expose overload and is not a parity acceptance run.
Do not compare saturated latency at different achieved rates as equal-load parity.

`run.py` launches once and follows the exact original invocation. It uses the
frozen matched deployment package, unchanged Kafka client, workload, SQL18,
gateway, default durability, CPU/memory limits and Java version. The 110k workload
was already included in that package. Launch requires completed six-run evidence,
terminal predecessor/runtime checks, idle locked hosts and over 150 GiB free.
No cloud changes have been made by this preparation. The earlier cached 85k
launcher remains separate and unexecuted.

Six local preparation tests pass: full collector verification and negative drift
cases, pending predecessor rejection before network/mutation, command contract,
source hashes, no launch replay on observation timeout, and changed-source
rejection. Collector tests use a clearly synthetic temporary historical fixture;
its configuration is substituted solely for verifier tests, never represented as
measured 110k performance. `prepare.py` records derivation from the earlier
launcher; output files refuse overwrite. An additional command-contract test was
added afterward. `source-hashes.json` pins the executed launcher and collector.

After final diagnostic review, execute from the repository root:

```
python3 -u benchmarks/omb/results/2026-11-11/capacity110k-launch-preparation/run.py
```

Any observation failure requires following the recorded invocation, never
rerunning launch. Report every complete result, including errors, scheduling
backlog and histogram saturation. A successful process exit is not a capacity pass.
