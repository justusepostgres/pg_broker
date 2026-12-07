"""Run the third fresh uncached/cached pair after the second pair is fully collected."""
from pathlib import Path
import sys,json,time,subprocess,hashlib,datetime
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
from read_only_collection import service
root=Path.cwd();prep=Path(__file__).resolve().parent
expected=json.loads((prep/'third-source-hashes.json').read_text())
def reviewed(name):
 p=prep/name
 assert hashlib.sha256(p.read_bytes()).hexdigest()==expected[name], 'reviewed sequence source changed'
 return str(p)
state=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
predecessor=json.loads((root/'.dev/omb-cloud-spiplan-default85k2.json').read_text())
assert predecessor['pair_phase']=='complete', 'second pair must pass full collection before third trial'
for unit, invocation in [(predecessor['unit'],predecessor['controller_invocation']),('omb-cloud-pair-018-spiplan-default85k-2.service',predecessor['pair_invocation'])]:
 status=service(state,unit,invocation)
 assert status['MainPID']=='0' and status['SubState']=='exited' and status['Result']=='success' and status['ExecMainStatus']=='0',status
for variant in ('default','cached'):
 short='spiplan-'+variant+'85k3'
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
