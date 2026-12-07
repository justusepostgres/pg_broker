"""Wait for the original archive, then run exactly one fresh control and candidate."""
from pathlib import Path
import sys,json,time,subprocess,hashlib,datetime
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
from read_only_collection import service
root=Path.cwd();prep=Path(__file__).resolve().parent
expected=json.loads((prep/'sequence-source-hashes.json').read_text())
def reviewed(name):
 p=prep/name
 assert hashlib.sha256(p.read_bytes()).hexdigest()==expected[name], 'reviewed sequence source changed'
 return str(p)
state=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
archive_path=root/'.dev/omb-archive-jdk21-85k3.json'
archive=json.loads(archive_path.read_text());deadline=time.monotonic()+7500
while True:
 status=service(state,archive['unit'],archive['invocation'])
 print(datetime.datetime.now(datetime.timezone.utc).isoformat(),'archive',status,flush=True)
 if status['MainPID']=='0':
  assert status['SubState']=='exited' and status['Result']=='success' and status['ExecMainStatus']=='0',status
  if json.loads(archive_path.read_text())['phase']=='complete':break
 assert time.monotonic()<deadline,'archive observation expired; do not relaunch'
 time.sleep(30)
for variant in ('default','cached'):
 short='spiplan-'+variant+'85k1'
 subprocess.run([sys.executable,reviewed('deploy-'+short+'.py')],check=True)
 marker=root/('.dev/omb-cloud-'+short+'.json');info=json.loads(marker.read_text())
 deadline=time.monotonic()+180;invocation=None
 while time.monotonic()<deadline:
  outer=service(state,info['unit'],info['controller_invocation'])
  r=ssh(state,['cat','/home/ubuntu/omb-cloud-controller/control-'+info['label']+'/state.json'],capture_output=True,text=True)
  if r.returncode==0:
   remote=json.loads(r.stdout)
   if remote.get('invocation'):invocation=remote['invocation'];break
  assert outer['MainPID']!='0',outer
  time.sleep(5)
 assert invocation,'pair observation expired; inspect original invocation, never replay launch'
 info.update(pair_invocation=invocation,pair_phase='observing');marker.write_text(json.dumps(info,indent=2)+'\n')
 subprocess.run([sys.executable,reviewed('collect-'+short+'.py'),invocation],check=True)
 deadline=time.monotonic()+120
 while True:
  outer=service(state,info['unit'],info['controller_invocation'])
  if outer['MainPID']=='0':
   assert outer['SubState']=='exited' and outer['Result']=='success' and outer['ExecMainStatus']=='0',outer
   break
  assert time.monotonic()<deadline,'outer completion observation expired'
  time.sleep(5)
 info=json.loads(marker.read_text());info['controller_status']=outer;marker.write_text(json.dumps(info,indent=2)+'\n')
 print('Collected',variant,info['comparison'],flush=True)
