"""Describe preserved partial evidence only; do not score the complete run."""
from datetime import datetime
import hashlib
import importlib.util
import json
from pathlib import Path

root = Path('benchmarks/omb/results/2026-11-11/spiplan-cached85k-3-interim')
spec = importlib.util.spec_from_file_location('server_analysis', 'benchmarks/omb/summarize-server.py')
analysis = importlib.util.module_from_spec(spec)
spec.loader.exec_module(analysis)
for role in ('server', 'client'):
    capture = json.loads((root/role/'capture.json').read_text())
    for name, expected in capture['hashes'].items():
        assert hashlib.sha256((root/role/name).read_bytes()).hexdigest() == expected
rows = [json.loads(line) for line in (root/'server/samples.jsonl').read_text().splitlines()]
periods = []
for name, start, end in [
    ('early_measurement', '00:33:07.751', '00:35:49.288'),
    ('short_recovered_segment', '00:35:49.288', '00:36:17.630452'),
]:
    start, end = ('2026-11-11T'+clock+'+00:00' for clock in (start, end))
    selected = [r for r in rows if datetime.fromisoformat(start) <=
                datetime.fromisoformat(r['at']) <= datetime.fromisoformat(end)]
    assert len(selected) >= 2 and not any('error' in r for r in selected)
    def io_counters(row):
        result = {}
        for line in row['cgroups']['db']['io.stat'].splitlines():
            fields = line.split()
            assert fields[0] not in result
            result[fields[0]] = {key:int(value) for key,value in
                                (field.split('=') for field in fields[1:])}
        return result
    before, after = (io_counters(row) for row in (selected[0], selected[-1]))
    assert before.keys() == after.keys()
    seconds = (datetime.fromisoformat(selected[-1]['at']) -
               datetime.fromisoformat(selected[0]['at'])).total_seconds()
    rates = {}
    for device, counters in before.items():
        assert counters.keys() == after[device].keys()
        assert all(after[device][key] >= value >= 0 for key,value in counters.items())
        rates[device] = {key:(after[device][key]-value)/seconds
                         for key,value in counters.items()}
    periods.append(dict(name=name, start=start, end=end, database_io_per_second=rates,
        analysis=analysis.summarize(root/'server/samples.jsonl', start, end)))
print(json.dumps(dict(periods=periods, total_samples=len(rows), discarded_bytes=0,
    scope='Incomplete descriptive capture; boundaries selected from observed client recovery, '
          'not independent acceptance windows. Full benchmark retains every measurement window. '
          'CPU differences and wait observations do not establish a cause. No complete-run '
          'latency or Kafka parity claim.'), indent=2, allow_nan=False))
