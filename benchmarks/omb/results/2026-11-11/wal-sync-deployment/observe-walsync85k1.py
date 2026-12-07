"""Observe one already-launched invocation, then collect; never launches workloads."""
from pathlib import Path
import sys,json,time,subprocess
sys.path.insert(0,str(Path('benchmarks/omb').resolve()))
from remote_client import ssh
from read_only_collection import service
root=Path.cwd();marker=root/'.dev/omb-cloud-walsync85k1.json'
info=json.loads(marker.read_text());assert info['phase']=='observing'
state=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
deadline=time.monotonic()+4200
pair=None
while time.monotonic()<deadline:
 status=service(state,info['unit'],info['controller_invocation'])
 print(json.dumps(status),flush=True)
 if status['MainPID']=='0':
  assert status['SubState']=='exited' and status['Result']=='success' and status['ExecMainStatus']=='0',status
 result=ssh(state,['cat','/home/ubuntu/omb-cloud-controller/control-018-walsync85k-1/state.json'],capture_output=True,text=True)
 if result.returncode==0:
  remote=json.loads(result.stdout)
  if remote.get('invocation'):
   pair=remote['invocation'];break
 if status['MainPID']=='0':raise RuntimeError('controller exited without a pair identity')
 time.sleep(30)
assert pair,'observation budget expired; original job untouched'
info.update(pair_invocation=pair,pair_phase='observing');marker.write_text(json.dumps(info,indent=2)+'\n')
subprocess.run([sys.executable,str(Path(__file__).with_name('collect-cloud-walsync85k1.py')),pair],check=True)
# Collector requires the exact paired service; also retain outer completion status.
status=service(state,info['unit'],info['controller_invocation'])
info=json.loads(marker.read_text());info['controller_status']=status;marker.write_text(json.dumps(info,indent=2)+'\n')
