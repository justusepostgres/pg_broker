"""Observe and collect one archive invocation; never launch workloads."""
from pathlib import Path
import sys,json,time,subprocess,datetime
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
from read_only_collection import service
root=Path.cwd();state=json.loads((root/'.dev/omb-archive-jdk21-85k3.json').read_text())
server=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
deadline=time.monotonic()+7500
while True:
 status=service(server,state['unit'],state['invocation'])
 print(datetime.datetime.now(datetime.timezone.utc).isoformat(),'archive',status,flush=True)
 if status['MainPID']=='0':
  assert status['SubState']=='exited' and status['Result']=='success' and status['ExecMainStatus']=='0',status
  break
 if time.monotonic()>deadline:raise TimeoutError('archive observer expired; original job was not stopped')
 time.sleep(30)
# Capture the durable journal before a new benchmark can start.
out=root/'benchmarks/omb/results/2026-11-10/archive-provisioning'
r=ssh(server,['cat','/home/ubuntu/results/omb-pair-018-jdk21-85k-3/archive-relocation.json'],capture_output=True,text=True,check=True)
journal=json.loads(r.stdout);assert journal['phase']=='complete'
(out/'jdk21-85k-3-completed-journal.json').write_text(r.stdout)
(out/'jdk21-85k-3-service.json').write_text(json.dumps(status,indent=2)+'\n')
state.update(phase='complete',status=status);(root/'.dev/omb-archive-jdk21-85k3.json').write_text(json.dumps(state,indent=2)+'\n')
