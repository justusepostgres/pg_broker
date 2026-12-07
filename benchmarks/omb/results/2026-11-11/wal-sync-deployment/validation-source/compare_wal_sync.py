#!/usr/bin/env python3
"""Compare an instrumented fdatasync baseline with an open_datasync candidate."""
import argparse
import hashlib
import json
from pathlib import Path
from compare_commit_delay import inspect, require


def compare(reference, candidate, reference_manifest, candidate_manifest):
    reference, candidate = Path(reference), Path(candidate)
    require(reference.resolve() != candidate.resolve(), 'duplicate run')
    manifests = [json.loads(Path(p).read_text()) for p in (reference_manifest, candidate_manifest)]
    # The two reviewed harness files add the experimental setting; all workload,
    # sampler, client and SQL sources must remain identical.
    allowed = {'controller/cloud-controller.py', 'server/oci-pair.sh'}
    contracts = [{k:v for k,v in m['hashes'].items() if k not in allowed} for m in manifests]
    require(contracts[0] == contracts[1], 'frozen client/SQL/sampler sources differ')
    for key in ('binary_sha256', 'sql_version', 'java'):
        require(manifests[0][key] == manifests[1][key], 'frozen environment differs: '+key)
    require(manifests[0]['sql_version'] == '0.1.18', 'SQL18 required')
    observations = []
    for path, manifest, method in zip((reference,candidate),manifests,('fdatasync','open_datasync')):
        sources = {name:manifest['hashes'][source] for name,source in
                   [('runner.sh','server/oci-pair.sh'),('sample-server.py','server/sample-server.py')]}
        for name,digest in manifest['hashes'].items():
            if name.startswith('sql/'):
                require(hashlib.sha256((path/name.split('/')[1]).read_bytes()).hexdigest()==digest,
                        'captured SQL differs')
        require((path/'gateway-sha256.txt').read_text().split()[0]==manifest['binary_sha256'],
                'binary differs from reviewed manifest')
        require((path/'java.txt').read_text().splitlines()[0].startswith('openjdk version "'+manifest['java']+'"'),
                'Java differs from reviewed manifest')
        observations.append(inspect(path,0,sources=sources,sql_version='0.1.18',wal_sync_method=method))
    old,a,stores_a = observations[0]
    new,b,stores_b = observations[1]
    require(not stores_a & stores_b, 'stores reused')
    a.pop('wal-settings.txt'); b.pop('wal-settings.txt')
    require(a==b, 'captured workload/resource configuration differs')
    require(json.loads((candidate/'instrumentation.json').read_text()).get('wal_sync_method')=='open_datasync',
            'candidate method not explicitly recorded')
    require((candidate/'wal-settings-after-restart.txt').read_text().strip()==
            'off|on|16MB|open_datasync|on|on|on', 'method/durability changed across restart')
    return dict(reference=old,candidate=new,
                candidate_publish_rate_ratio=new['publish_msg_s_mean']/old['publish_msg_s_mean'] if old['publish_msg_s_mean'] else None,
                candidate_end_to_end_p99_ratio=new['end_to_end_p99_ms']/old['end_to_end_p99_ms'] if old['end_to_end_p99_ms'] else None,
                scope='One instrumented fresh-store WAL sync experiment, not Kafka parity or repeatability. '
                      'open_datasync performs synchronization during writes; absent separate wal_sync calls do not mean zero durability cost. '
                      'All measurement windows, errors and histogram censoring remain part of the result.')


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('reference'); parser.add_argument('candidate')
    parser.add_argument('--reference-manifest',required=True)
    parser.add_argument('--candidate-manifest',required=True)
    args=parser.parse_args()
    print(json.dumps(compare(args.reference,args.candidate,args.reference_manifest,args.candidate_manifest),indent=2,allow_nan=False))
