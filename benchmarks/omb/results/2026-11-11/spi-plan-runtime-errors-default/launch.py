from pathlib import Path
import sys,json,hashlib,shlex
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
from read_only_collection import service
root=Path.cwd();out=root/'benchmarks/omb/results/2026-11-11/spi-plan-runtime-errors-default'
marker=root/'.dev/omb-spiplan018-runtime-errors-default.json';assert not marker.exists()
state=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
previous=json.loads((root/'.dev/omb-cloud-spiplan-default85k2.json').read_text())
assert previous['pair_phase']=='complete', 'reverse performance pair must be collected first'
checks=[(previous['unit'],previous['controller_invocation']),('omb-cloud-pair-018-spiplan-default85k-2.service',previous['pair_invocation'])]
runtime=json.loads((root/'.dev/omb-spiplan018-runtime-errors-cached.json').read_text())
assert runtime['phase']=='verified'
checks.append((runtime['unit'],runtime['invocation']))
for unit,invocation in checks:
 s=service(state,unit,invocation)
 assert s['MainPID']=='0' and s['SubState']=='exited' and s['Result']=='success' and s['ExecMainStatus']=='0',s
bundle=(root/'.dev/spiplan018-runtime-errors-default-tests.tar.gz').read_bytes();digest=hashlib.sha256(bundle).hexdigest();assert digest==json.loads((out/'bundle.json').read_text())['sha256']
script=(out/'run.sh').read_bytes()
info=dict(phase='upload-requested',unit='omb-spiplan018-runtime-errors-default.service',source_sha256=digest,script_sha256=hashlib.sha256(script).hexdigest())
with marker.open('x') as f:json.dump(info,f,indent=2)
for name,data in [('spiplan018-runtime-errors-default-tests.tar.gz',bundle),('run-spiplan018-runtime-errors-default.sh',script)]:
 ssh(state,['bash','-c','set -e; set -o noclobber; cat > '+shlex.quote('/home/ubuntu/'+name)],input=data,capture_output=True,check=True)
info['phase']='launch-requested';marker.write_text(json.dumps(info,indent=2)+'\n')
ssh(state,['sudo','systemd-run','--unit='+info['unit'],'--uid=ubuntu','--property=RuntimeMaxSec=1200','--property=RemainAfterExit=yes','/bin/bash','/home/ubuntu/run-spiplan018-runtime-errors-default.sh'],capture_output=True,check=True)
r=ssh(state,['systemctl','show',info['unit'],'-p','InvocationID','-p','MainPID','-p','SubState','-p','Result','-p','ExecMainStatus'],text=True,capture_output=True,check=True)
s=dict(line.split('=',1) for line in r.stdout.splitlines());assert s['InvocationID']
info.update(phase='observing',invocation=s['InvocationID'],observed=s);marker.write_text(json.dumps(info,indent=2)+'\n');(out/'launch.json').write_text(json.dumps(info,indent=2)+'\n');print(json.dumps(info,indent=2))
