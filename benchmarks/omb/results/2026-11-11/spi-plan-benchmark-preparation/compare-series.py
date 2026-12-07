"""Report a consecutive series of completed append-plan diagnostics, without acceptance claims."""
import argparse
from datetime import datetime
import hashlib
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path('benchmarks/omb').resolve()))
from compare_append_plan import compare


def validate_runs(runs):
    """Reject overlapping lifetimes and reused storage, including across pairs."""
    stores = set()
    for run in runs:
        current = set(run['stores'])
        if not current or stores & current:
            raise ValueError('storage reused across diagnostic runs')
        stores.update(current)
        start, end = (datetime.fromisoformat(run[key]) for key in ('start','end'))
        if start.tzinfo is None or end.tzinfo is None or start >= end:
            raise ValueError('invalid diagnostic lifetime')
    ordered = sorted(runs, key=lambda run:datetime.fromisoformat(run['start']))
    for first, second in zip(ordered, ordered[1:]):
        if datetime.fromisoformat(first['end']) > datetime.fromisoformat(second['start']):
            raise ValueError('diagnostic lifetimes overlap')
    return [run['label'] for run in ordered]


def series(base, count):
    if count < 1:
        raise ValueError('at least one consecutive pair required')
    base = Path(base)
    manifest = base/'spi-plan-deployment/manifest.json'
    reports, runs = [], []
    for trial in range(1, count+1):
        paths = [base/f'spiplan-{variant}85k-{trial}' for variant in ('default','cached')]
        # Missing or incomplete trials fail here; no globbing, skipping or best-run selection.
        report = compare(*paths, manifest)
        if trial > 1:
            # Also validate the immutable contract across pairs, not just within each pair.
            compare(base/'spiplan-default85k-1', paths[1], manifest)
        reports.append(dict(trial=trial, comparison=report))
        for path, variant in zip(paths, ('default','cached')):
            snapshots = [json.loads((path/f'diagnostic-stats-{side}.json').read_text())
                         for side in ('before','after')]
            files = ('broker.json','broker.json.log','diagnostic-stats-before.json',
                     'diagnostic-stats-after.json','broker-limits.txt')
            runs.append(dict(label=path.name, variant=variant, trial=trial,
                             start=snapshots[0]['captured_at'], end=snapshots[1]['captured_at'],
                             stores=[line.split()[0] for line in (path/'broker-limits.txt').read_text().splitlines()],
                             hashes={name:hashlib.sha256((path/name).read_bytes()).hexdigest() for name in files}))
    order = validate_runs(runs)
    return dict(pairs=reports, runs=runs, chronological_order=order,
                scope='All consecutive completed pairs from trial 1 are reported individually. '
                      'Instrumented broker-only diagnostics; no causal attribution, performance acceptance, '
                      'sustainable-capacity, Kafka-parity or distributed-scaling claim.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pairs', type=int, required=True)
    parser.add_argument('--base', type=Path, default=Path('benchmarks/omb/results/2026-11-11'))
    args = parser.parse_args()
    print(json.dumps(series(args.base, args.pairs), indent=2, allow_nan=False))
