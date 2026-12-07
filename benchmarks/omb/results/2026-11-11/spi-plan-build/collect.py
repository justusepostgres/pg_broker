"""Read-only collection of one exact build invocation; never launch/retry a build."""
from pathlib import Path
import sys,json,hashlib
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
from read_only_collection import service
root=Path.cwd();marker=root/'.dev/omb-spiplan018-build.json';info=json.loads(marker.read_text())
state=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
status=service(state,info['unit'],info['invocation']);print(json.dumps(status),flush=True)
assert status['MainPID']=='0' and status['SubState']=='exited' and status['Result']=='success' and status['ExecMainStatus']=='0','build not successfully complete'
evidence=root/'benchmarks/omb/results/2026-11-11/spi-plan-build'
for name in ['rust-version.txt','postgres-version.txt','default-linkage.txt','cached-linkage.txt','SHA256SUMS','complete.txt']:
 r=ssh(state,['cat',info['output']+'/'+name],capture_output=True,check=True)
 (evidence/name).write_bytes(r.stdout)
assert (evidence/'rust-version.txt').read_text().startswith('rustc 1.92.0 ')
assert (evidence/'postgres-version.txt').read_text().strip()=='PostgreSQL 17.5'
assert 'not found' not in (evidence/'cached-linkage.txt').read_text()+(evidence/'default-linkage.txt').read_text()
with (evidence/'build.log').open('wb') as f:
 ssh(state,['sudo','docker','logs','omb-build-spiplan018'],stdout=f,stderr=-2,check=True)
# Copy the bounded build artifacts locally as well; they are Linux libraries, not installed on macOS.
for line in (evidence/'SHA256SUMS').read_text().splitlines():
 digest,name=line.split();assert name in ('pg_broker-default.so','pg_broker-cached.so')
 r=ssh(state,['cat',info['output']+'/'+name],capture_output=True,check=True)
 assert len(r.stdout)<32*1024*1024 and hashlib.sha256(r.stdout).hexdigest()==digest
 (evidence/name).write_bytes(r.stdout)
info.update(phase='build-complete',status=status,local_results=str(evidence),scope='Both release libraries built; cloud runtime and Kafka benchmark not yet verified.')
marker.write_text(json.dumps(info,indent=2)+'\n');(evidence/'result.json').write_text(json.dumps(info,indent=2)+'\n')
