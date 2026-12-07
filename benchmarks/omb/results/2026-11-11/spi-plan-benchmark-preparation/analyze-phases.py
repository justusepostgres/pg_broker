"""Describe complete diagnostic windows; this is not a capacity acceptance gate."""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path('benchmarks/omb').resolve()))
from compare_commit_delay import analysis
from measurement import verify_measurement


def bounds(log, duration, before, after):
    clocks = re.findall(r'^(\d{2}:\d{2}:\d{2}\.\d{3}) .*Starting benchmark traffic \(', log, re.M)
    if len(clocks) != 1:
        raise ValueError('unique measurement start required')
    before, after = analysis.timestamp(before), analysis.timestamp(after)
    before, after = before.astimezone(timezone.utc), after.astimezone(timezone.utc)
    if not 0 < (after-before).total_seconds() < 86400:
        raise ValueError('diagnostic lifetime must be positive and less than one day')
    candidates = []
    for day in (before.date(), after.date()):
        start = datetime.fromisoformat(str(day)+'T'+clocks[0]+'+00:00')
        end = start + timedelta(seconds=duration)
        if before <= start < end <= after and (start, end) not in candidates:
            candidates.append((start, end))
    if len(candidates) != 1:
        raise ValueError('measurement not uniquely enclosed by UTC snapshots')
    return candidates[0]


def summarize(directory):
    p = Path(directory)
    if not (p/'complete.txt').read_text().strip():
        raise ValueError('completed run required')
    names = ('broker.json', 'broker.json.log', 'samples.jsonl',
             'diagnostic-stats-before.json', 'diagnostic-stats-after.json')
    contents = {name:(p/name).read_bytes() for name in names}
    data = json.loads(contents['broker.json'])
    log = contents['broker.json.log'].decode()
    measurement = verify_measurement(data, log, 15, require_timing=True)
    snapshots = [json.loads(contents[f'diagnostic-stats-{side}.json']) for side in ('before','after')]
    start, end = bounds(log, measurement['measured_seconds'],
                        snapshots[0]['captured_at'], snapshots[1]['captured_at'])
    middle = start + (end-start)/2
    periods = []
    for name, first, last in [('full',start,end),('first_half',start,middle),('second_half',middle,end)]:
        result = analysis.summarize(p/'samples.jsonl', first.isoformat(), last.isoformat())
        periods.append(dict(period=name, start=first.isoformat(), end=last.isoformat(), analysis=result))
    return dict(periods=periods, database_lifetime=analysis.database_delta(*snapshots),
                source_hashes={name:hashlib.sha256(content).hexdigest() for name,content in contents.items()},
                scope='Every measurement window is retained. Equal halves are descriptive, not alternative acceptance windows. '
                      'Database deltas include warmup and shutdown; wait observations are not durations or causal proof.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    args = parser.parse_args()
    print(json.dumps(summarize(args.directory), indent=2, allow_nan=False))
