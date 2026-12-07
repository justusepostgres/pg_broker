"""Freeze a matched-candidate package locally; no upload or launch."""
import gzip
import hashlib
import io
import json
from pathlib import Path
import tarfile

BASE = Path('benchmarks/omb/results/2026-11-11')
CHANGED = {'controller/cloud-controller.py','controller/compare.py',
           'controller/environment.py','server/oci-pair.sh'}


def archive(files):
    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode='wb', mtime=0, filename='') as compressed:
        with tarfile.open(fileobj=compressed, mode='w') as tar:
            for name, data in sorted(files.items()):
                item = tarfile.TarInfo(name)
                item.mode = 0o644; item.size = len(data)
                tar.addfile(item, io.BytesIO(data))
    return buffer.getvalue()


def package():
    old = BASE/'spi-plan-deployment'
    previous = json.loads((old/'manifest.json').read_text())
    files = {}
    for name, digest in previous['hashes'].items():
        data = (old/name).read_bytes()
        assert hashlib.sha256(data).hexdigest() == digest, name
        if name in CHANGED:
            data = (Path('benchmarks/omb')/name.split('/',1)[1]).read_bytes()
            reviewed = BASE/'spi-plan-matched-harness-preparation/source/benchmarks/omb'/name.split('/',1)[1]
            assert data == reviewed.read_bytes(), 'harness changed after review: '+name
        files[name] = data
    assert {name for name, data in files.items()
            if hashlib.sha256(data).hexdigest()!=previous['hashes'][name]} == CHANGED
    libraries = json.loads((BASE/'spi-plan-error-runtime-verification.json').read_text())['results']
    assert {item['variant'] for item in libraries} == {'cached','default'}
    for item in libraries:
        assert item['tests']==9 and item['repeated_after_restart']==6
        result=json.loads((BASE/('spi-plan-runtime-errors-'+item['variant'])/'result.json').read_text())
        assert result['phase']=='verified' and result['invocation']==item['invocation']
    manifest = dict(previous,
        hashes={name:hashlib.sha256(data).hexdigest() for name,data in files.items()},
        append_plan_libraries=libraries,
        preconditions=[
            'Complete and collect all three diagnostic pairs; inspect all results before deployment',
            'Both expanded Linux runtime checks verified; check exact terminal invocations',
            'Both hosts idle; install under workload locks; enforce fresh labels/stores and disk headroom',
            'Verify Java, image, binary, storage profile, all source hashes and the selected library',
            'Explicit candidate-pair, SQL18 and gateway/runner/extension hashes; no diagnostic timing',
            'Keep the existing client, workload, resources and durability settings; never replay a timed-out launch'],
        scope='Prepared fixed-load RF1 Kafka/extension-candidate comparison, not a deployed result or capacity/scaling acceptance.')
    files['manifest.json']=(json.dumps(manifest,indent=2,sort_keys=True)+'\n').encode()
    return files, archive(files)


if __name__=='__main__':
    files, bundle = package()
    out=BASE/'spi-plan-matched-deployment';out.mkdir(exist_ok=False)
    for name,data in files.items():
        target=out/name;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(data)
    with Path('.dev/spi-plan-matched-deployment.tar.gz').open('xb') as target:target.write(bundle)
    (out/'bundle.json').write_text(json.dumps(dict(sha256=hashlib.sha256(bundle).hexdigest(),entries=len(files),bytes=len(bundle)),indent=2)+'\n')
    (out/'SHA256SUMS').write_text(''.join(hashlib.sha256(p.read_bytes()).hexdigest()+'  '+str(p.relative_to(out))+'\n'
                                       for p in sorted(out.rglob('*')) if p.is_file() and p.name!='SHA256SUMS'))
