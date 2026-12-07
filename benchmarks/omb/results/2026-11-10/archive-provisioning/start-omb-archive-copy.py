from pathlib import Path
import json,hashlib,sys
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
root=Path.cwd();marker=root/'.dev/omb-archive-capacity85k1.json';assert not marker.exists()
mount=json.loads((root/'.dev/oci-omb-archive-format.json').read_text());assert mount['phase']=='mounted'
server=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
source=(root/'benchmarks/omb/archive_kafka_store.py').read_bytes();digest=hashlib.sha256(source).hexdigest();remote='/root/omb-archive-'+digest+'.py'
state=dict(phase='install-requested',unit='omb-archive-capacity85k-1.service',source_sha256=digest,remote_code=remote,archive_uuid=mount['uuid'],label='018-capacity85k-1',original_pair_invocation='e3e4046642094bc19b7be1ccfe9f093e')
marker.write_text(json.dumps(state,indent=2)+'\n')
program="import sys,hashlib,pathlib; data=sys.stdin.buffer.read(65537); assert len(data)<=65536 and hashlib.sha256(data).hexdigest()==sys.argv[1]; p=pathlib.Path(sys.argv[2]); f=p.open('xb'); f.write(data); f.close(); p.chmod(0o600)"
ssh(server,['sudo','python3','-c',program,digest,remote],input=source,capture_output=True,check=True)
state['phase']='launch-requested';marker.write_text(json.dumps(state,indent=2)+'\n')
ssh(server,['sudo','systemd-run','--unit='+state['unit'],'--property=RuntimeMaxSec=7200','--property=RemainAfterExit=yes','--property=MemoryMax=1G','/usr/bin/python3',remote,state['label'],'--invocation',state['original_pair_invocation'],'--archive-uuid',mount['uuid'],'--reclaim'],capture_output=True,check=True)
r=ssh(server,['systemctl','show',state['unit'],'-p','InvocationID','-p','MainPID','-p','SubState','-p','Result','-p','ExecMainStatus'],capture_output=True,text=True,check=True)
observed=dict(line.split('=',1) for line in r.stdout.splitlines());assert observed['InvocationID']
state.update(phase='observing',invocation=observed['InvocationID'],observed=observed);marker.write_text(json.dumps(state,indent=2)+'\n');print(json.dumps(state,indent=2))
