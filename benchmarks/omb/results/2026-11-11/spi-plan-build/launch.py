from pathlib import Path
import json,hashlib,sys,shlex
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
from read_only_collection import service
from compare_wal_sync import compare
root=Path.cwd();base=root/'benchmarks/omb/results/2026-11-11';evidence=base/'spi-plan-build'
marker=root/'.dev/omb-spiplan018-build.json';assert not marker.exists(),'Inspect prior intent rather than replay'
previous=json.loads((root/'.dev/omb-cloud-walsync85k1.json').read_text());assert previous['pair_phase']=='complete'
compare(base/'startup85k-1',base/'walsync85k-1',base/'startup-diagnostic-deployment/manifest.json',base/'wal-sync-deployment/manifest.json')
server=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
for unit,invocation in [(previous['unit'],previous['controller_invocation']),('omb-cloud-pair-018-walsync85k-1.service',previous['pair_invocation'])]:
 status=service(server,unit,invocation)
 assert status['MainPID']=='0' and status['SubState']=='exited' and status['Result']=='success' and status['ExecMainStatus']=='0'
bundle=(root/'.dev/omb-spiplan018-source.tar.gz').read_bytes();digest=hashlib.sha256(bundle).hexdigest()
assert digest==json.loads((evidence/'bundle.json').read_text())['sha256']
script=(evidence/'build.sh').read_bytes()
info=dict(phase='upload-requested',unit='omb-build-spiplan018.service',source_sha256=digest,script_sha256=hashlib.sha256(script).hexdigest(),output='/home/ubuntu/candidate-spiplan018',builder='sha256:dccffb5d7a3ac4a4ae357dfcf851613e38a1d8b0ee25d7834f75185aee827c28')
with marker.open('x') as f:json.dump(info,f,indent=2)
for name,data in [('omb-spiplan018-source.tar.gz',bundle),('omb-spiplan018-source.sha256',(digest+'  omb-spiplan018-source.tar.gz\n').encode()),('build-spiplan018.sh',script)]:
 ssh(server,['bash','-c','set -e; set -o noclobber; cat > '+shlex.quote('/home/ubuntu/'+name)],input=data,capture_output=True,check=True)
info['phase']='launch-requested';marker.write_text(json.dumps(info,indent=2)+'\n')
ssh(server,['sudo','systemd-run','--unit='+info['unit'],'--uid=ubuntu','--property=RuntimeMaxSec=900','--property=RemainAfterExit=yes','/bin/bash','/home/ubuntu/build-spiplan018.sh'],capture_output=True,check=True)
r=ssh(server,['systemctl','show',info['unit'],'-p','InvocationID','-p','MainPID','-p','SubState','-p','Result','-p','ExecMainStatus'],text=True,capture_output=True,check=True)
status=dict(line.split('=',1) for line in r.stdout.splitlines());assert status['InvocationID']
info.update(phase='observing',invocation=status['InvocationID'],observed=status);marker.write_text(json.dumps(info,indent=2)+'\n')
(evidence/'launch.json').write_text(json.dumps(info,indent=2)+'\n');print(json.dumps(info,indent=2))
