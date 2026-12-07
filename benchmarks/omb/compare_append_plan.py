#!/usr/bin/env python3
"""Compare fresh instrumented runs of the two validated Linux extension builds."""
import argparse
import hashlib
import json
from pathlib import Path
from compare_commit_delay import inspect, require

LIBRARIES = {
    'default': '6cb0bce459ca32035f45105e6d974df2574258696088a51307ec5634c2ddc7d3',
    'cached': '54980f7a3ceab591e9bfd3eda0c040b6fc26bb6e20096237d341192c8272fa3f',
}


def compare(reference, candidate, manifest_path):
    paths = [Path(reference), Path(candidate)]
    require(paths[0].resolve() != paths[1].resolve(), 'duplicate run')
    manifest = json.loads(Path(manifest_path).read_text())
    require(manifest['sql_version'] == '0.1.18', 'SQL18 required')
    observations = []
    for path, variant in zip(paths, ('default', 'cached')):
        require((path/'append-plan-variant.txt').read_text().strip() == variant, 'variant differs')
        for name in ('extension-binary.txt', 'extension-after-restart.txt'):
            require((path/name).read_text().split()[0] == LIBRARIES[variant], 'unverified extension library')
        require((path/'wal-settings-after-restart.txt').read_text().strip() ==
                'off|on|16MB|fdatasync|on|on|on', 'restart durability differs')
        require((path/'gateway-sha256.txt').read_text().split()[0] == manifest['binary_sha256'], 'gateway differs')
        require((path/'java.txt').read_text().splitlines()[0].startswith('openjdk version "'+manifest['java']+'"'), 'Java differs')
        for name, digest in manifest['hashes'].items():
            if name.startswith('sql/'):
                require(hashlib.sha256((path/name.split('/')[1]).read_bytes()).hexdigest() == digest, 'SQL differs')
        sources = {name:manifest['hashes'][source] for name,source in
                   [('runner.sh','server/oci-pair.sh'),('sample-server.py','server/sample-server.py')]}
        observations.append(inspect(path, 0, sources=sources, sql_version='0.1.18'))
    old, a, stores_a = observations[0]
    new, b, stores_b = observations[1]
    require(not stores_a & stores_b, 'stores reused')
    a.pop('extension-binary.txt'); b.pop('extension-binary.txt')
    require(a == b, 'configuration differs beyond extension variant')
    return dict(reference=old, candidate=new, libraries=LIBRARIES,
                candidate_publish_rate_ratio=new['publish_msg_s_mean']/old['publish_msg_s_mean'] if old['publish_msg_s_mean'] else None,
                candidate_end_to_end_p99_ratio=new['end_to_end_p99_ms']/old['end_to_end_p99_ms'] if old['end_to_end_p99_ms'] else None,
                scope='One instrumented fresh-store append-plan comparison. All windows, delays and errors retained. '
                      'Not repeatability, sustainable capacity, Kafka parity, or distributed scaling evidence.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('reference'); parser.add_argument('candidate')
    parser.add_argument('--manifest', required=True)
    args = parser.parse_args()
    print(json.dumps(compare(args.reference, args.candidate, args.manifest), indent=2, allow_nan=False))
