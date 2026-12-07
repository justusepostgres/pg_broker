"""Prepare, but never deploy, the expanded Linux correctness checks."""
import ast
import hashlib
import io
import json
from pathlib import Path
import tarfile

root = Path.cwd()
base = root/'benchmarks/omb/results/2026-11-11'
original = base/'spi-plan-runtime-7'
old_bundle = (root/'.dev/spiplan018-runtime-7-tests.tar.gz').read_bytes()
assert hashlib.sha256(old_bundle).hexdigest() == json.loads((original/'bundle.json').read_text())['sha256']
with tarfile.open(fileobj=io.BytesIO(old_bundle), mode='r:gz') as archive:
    files = {member.name:archive.extractfile(member).read() for member in archive.getmembers()}
files['tests/test_spi_plan_cache.py'] = (root/'tests/test_spi_plan_cache.py').read_bytes()
stream = io.BytesIO()
with tarfile.open(fileobj=stream, mode='w:gz') as archive:
    for name, content in files.items():
        info = tarfile.TarInfo(name); info.size = len(content); info.mode = 0o644
        archive.addfile(info, io.BytesIO(content))
bundle = stream.getvalue()
digest = hashlib.sha256(bundle).hexdigest()
for variant in ('cached','default'):
    ident = 'errors-'+variant
    out = base/('spi-plan-runtime-'+ident)
    out.mkdir(exist_ok=False)
    (root/('.dev/spiplan018-runtime-'+ident+'-tests.tar.gz')).write_bytes(bundle)
    (out/'bundle.json').write_text(json.dumps(dict(sha256=digest, files={name:hashlib.sha256(content).hexdigest() for name,content in files.items()}), indent=2)+'\n')
    source = original if variant == 'cached' else base/'spi-plan-runtime-default'
    old = '7' if variant == 'cached' else 'default'
    for name in ('run.sh','launch.py','collect.py'):
        text = (source/name).read_text().replace('runtime-'+old, 'runtime-'+ident)
        if name == 'run.sh':
            text = text.replace(json.loads((source/'bundle.json').read_text())['sha256'], digest)
        elif name == 'collect.py':
            text = text.replace("'8 passed'", "'9 passed'").replace("'5 passed'", "'6 passed'")
            text = text.replace('tests=8,repeated_after_restart=5','tests=9,repeated_after_restart=6')
        else:
            start = text.index('previous=json.loads'); end = text.index('bundle=', start)
            gate = """previous=json.loads((root/'.dev/omb-cloud-spiplan-default85k2.json').read_text())
assert previous['pair_phase']=='complete', 'reverse performance pair must be collected first'
checks=[(previous['unit'],previous['controller_invocation']),('omb-cloud-pair-018-spiplan-default85k-2.service',previous['pair_invocation'])]
"""
            if variant == 'default':
                gate += """runtime=json.loads((root/'.dev/omb-spiplan018-runtime-errors-cached.json').read_text())
assert runtime['phase']=='verified'
checks.append((runtime['unit'],runtime['invocation']))
"""
            gate += """for unit,invocation in checks:
 s=service(state,unit,invocation)
 assert s['MainPID']=='0' and s['SubState']=='exited' and s['Result']=='success' and s['ExecMainStatus']=='0',s
"""
            text = text[:start]+gate+text[end:]
        if name.endswith('.py'): ast.parse(text)
        (out/name).write_text(text)
    (out/'SHA256SUMS').write_text(''.join(hashlib.sha256(p.read_bytes()).hexdigest()+'  '+p.name+'\n' for p in sorted(out.iterdir()) if p.is_file()))
