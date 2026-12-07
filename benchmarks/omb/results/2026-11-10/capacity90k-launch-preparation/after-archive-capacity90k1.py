"""Observe one archive invocation, then launch and collect one authorized repeat."""
from pathlib import Path
import sys,json,time,subprocess,datetime
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
from read_only_collection import service
root=Path.cwd();state=json.loads((root/'.dev/omb-archive-jdk21-85k1.json').read_text())
server=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
assert not (root/'.dev/omb-cloud-capacity90k1.json').exists(), 'repeat intent already exists: follow it, never replay'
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
r=ssh(server,['cat','/home/ubuntu/results/omb-pair-018-jdk21-85k-1/archive-relocation.json'],capture_output=True,text=True,check=True)
journal=json.loads(r.stdout);assert journal['phase']=='complete'
(out/'jdk21-85k-1-completed-journal.json').write_text(r.stdout)
(out/'jdk21-85k-1-service.json').write_text(json.dumps(status,indent=2)+'\n')
state.update(phase='complete',status=status);(root/'.dev/omb-archive-jdk21-85k1.json').write_text(json.dumps(state,indent=2)+'\n')
# This launcher checks exact predecessors, archive UUID/space, frozen hashes and Java.
# There is intentionally no retry around this mutation.
subprocess.run([sys.executable,'.dev/deploy-capacity90k1.py'],check=True)
marker=root/'.dev/omb-cloud-capacity90k1.json';repeat=json.loads(marker.read_text())
deadline=time.monotonic()+180
while True:
 controller=service(server,repeat['unit'],repeat['controller_invocation'])
 r=ssh(server,['systemctl','show','omb-cloud-pair-018-capacity90k-1.service','-p','InvocationID','-p','MainPID','-p','SubState'],capture_output=True,text=True,check=True)
 pair=dict(line.split('=',1) for line in r.stdout.splitlines())
 if pair.get('InvocationID'):break
 assert controller['MainPID']!='0',controller
 if time.monotonic()>deadline:raise TimeoutError('pair observation expired; inspect existing controller, never relaunch')
 time.sleep(5)
repeat.update(pair_phase='running',pair_invocation=pair['InvocationID']);marker.write_text(json.dumps(repeat,indent=2)+'\n')
subprocess.run([sys.executable,'.dev/collect-cloud-capacity90k1.py',pair['InvocationID']],check=True)

