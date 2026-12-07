"""Observe one archive invocation, then launch and collect one authorized repeat."""
from pathlib import Path
import sys,json,time,subprocess,datetime
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
from read_only_collection import service
root=Path.cwd();state=json.loads((root/'.dev/omb-archive-capacity85k2.json').read_text())
server=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
assert not (root/'.dev/omb-cloud-jdk21-85k3.json').exists(), 'repeat intent already exists: follow it, never replay'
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
r=ssh(server,['cat','/home/ubuntu/results/omb-pair-018-capacity85k-2/archive-relocation.json'],capture_output=True,text=True,check=True)
journal=json.loads(r.stdout);assert journal['phase']=='complete'
(out/'capacity85k-2-completed-journal.json').write_text(r.stdout)
(out/'capacity85k-2-service.json').write_text(json.dumps(status,indent=2)+'\n')
state.update(phase='complete',status=status);(root/'.dev/omb-archive-capacity85k2.json').write_text(json.dumps(state,indent=2)+'\n')
# This launcher checks exact predecessors, archive UUID/space, frozen hashes and Java.
# There is intentionally no retry around this mutation.
subprocess.run([sys.executable,'.dev/launch-jdk21-85k3.py'],check=True)
marker=root/'.dev/omb-cloud-jdk21-85k3.json';repeat=json.loads(marker.read_text())
deadline=time.monotonic()+180
while True:
 controller=service(server,repeat['unit'],repeat['controller_invocation'])
 r=ssh(server,['systemctl','show','omb-cloud-pair-018-jdk21-85k-3.service','-p','InvocationID','-p','MainPID','-p','SubState'],capture_output=True,text=True,check=True)
 pair=dict(line.split('=',1) for line in r.stdout.splitlines())
 if pair.get('InvocationID'):break
 assert controller['MainPID']!='0',controller
 if time.monotonic()>deadline:raise TimeoutError('pair observation expired; inspect existing controller, never relaunch')
 time.sleep(5)
repeat.update(pair_phase='running',pair_invocation=pair['InvocationID']);marker.write_text(json.dumps(repeat,indent=2)+'\n')
subprocess.run([sys.executable,'.dev/collect-cloud-jdk21-85k3.py',pair['InvocationID']],check=True)

# Publish the three-trial comparison only after every individual collection passes.
from compare import compare
base=root/'benchmarks/omb/results/2026-11-10'
manifest=json.loads((base/'jdk21-85k-deployment/manifest.json').read_text())
directories=[base/f'jdk21-85k-{n}' for n in (1,2,3)]
report=compare(directories,verify_environment=True,expected_sql_version='0.1.18',expected_gateway_sha256=manifest['binary_sha256'])
assert report['trial_count']==3 and report['at_least_three_trials']
for trial in report['trials']:
 assert trial['offered_messages_per_second']==85000
 for system in ('kafka','broker'):
  assert trial['results'][system]['measurement']['timing_verified']
output=base/'jdk21-85k-trials-1-3.json'
with output.open('x') as file:
 json.dump(report,file,indent=2,allow_nan=False);file.write('\n')
print('Verified three-trial comparison:',output,flush=True)
