# Partial cached trial 3 capture

Bounded reads of existing server samples and client logs, taken at 00:36:17 UTC
on 2026-11-11 during the original diagnostic. Each capture records the exact
service invocation and file hashes. This is incomplete evidence, not acceptance.
No new profiling or database query was added to the live run.

The measurement began at 00:33:07.751 UTC. Client scheduling delay had recovered
by the 00:35:49.288 report. The early segment has 81 samples covering 160.011
seconds; database/gateway mean CPU usage is 0.781/0.334 cores. The short recovered
segment has 14 samples covering 26.002 seconds and 0.911/0.357 cores. Both contain
WAL-sync wait observations. These differences do not establish causality;
wait counts are not durations, and the segments have unequal lengths selected
after observing recovery. All raw JSONL records parsed; no bytes were discarded.

Reproduce `analysis.json` from the repository root with the adjacent
`spiplan-cached85k-3-interim-preparation/analyze.py`. It checks capture hashes first.
The complete run must retain the slow initial windows. This capture provides no
complete-run score and does not justify enabling the plan cache by default.

The existing database cgroup counters for device `8:0` show 8.442 MB/sec of
writes and 427.4 write operations/sec in the early segment, versus 9.028 MB/sec
and 491.5 operations/sec in the short recovered segment (decimal MB). Both
show zero read-byte growth. These are charged block-I/O counters, not record
throughput or storage service latency; they do not establish a disk bottleneck.

The client was already behind its schedule during warmup: the final warmup
window reported 798,779 us average scheduling delay, followed by 1,144,035 us
in the first measurement window. The pinned upstream `LocalWorker.resetStats`
resets latency statistics, while the existing `UniformRateLimiter` keeps its
scheduled operation times. This explains why warmup delay can carry into
measurement; it does not explain what caused the initial slowdown. No client
code or warmup duration was changed.
