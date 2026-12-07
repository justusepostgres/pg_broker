"""Wait for one verified diagnostic, then run one isolated WAL filesystem probe."""
from pathlib import Path
import ast, datetime, hashlib, json, subprocess, sys, time
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
from read_only_collection import service
from summarize import summarize
from measurement import verify_measurement
root=Path.cwd()
server=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
previous=root/'.dev/omb-cloud-startup85k1.json'
marker=root/'.dev/omb-wal-sync1.json'
assert not marker.exists(), 'existing probe intent: inspect it, never replay'
initial=json.loads(previous.read_text())
assert initial['pair_invocation']=='5e6813af151f42828ee97caae38200b5'
assert initial['controller_invocation']=='a9a34a6e9b144a2aaaa7ac50f0d3307c'
deadline=time.monotonic()+3600
while True:
 status=service(server,'omb-cloud-pair-018-startup85k-1.service',initial['pair_invocation'])
 print(datetime.datetime.now(datetime.timezone.utc).isoformat(),status,flush=True)
 current=json.loads(previous.read_text())
 assert current['pair_invocation']==initial['pair_invocation']
 if status['MainPID']=='0':
  assert status['SubState']=='exited' and status['Result']=='success' and status['ExecMainStatus']=='0'
  if current.get('pair_phase')=='complete':
   controller=service(server,initial['unit'],initial['controller_invocation'])
   if controller['MainPID']=='0':
    assert controller['SubState']=='exited' and controller['Result']=='success' and controller['ExecMainStatus']=='0'
    break
 if time.monotonic()>deadline:raise TimeoutError('observer expired; inspect existing invocation, never restart')
 time.sleep(30)
# Re-run the tested pure evidence verifier without executing collector launch code.
source=root/'benchmarks/omb/results/2026-11-11/startup85k-launch-preparation/collect-cloud-startup85k1.py'
fn=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef) and n.name=='compare')
scope=dict(Path=Path,json=json,hashlib=hashlib,summarize=summarize,verify_measurement=verify_measurement)
exec(compile(ast.Module(body=[fn],type_ignores=[]),str(source),'exec'),scope)
scope['compare']([root/'benchmarks/omb/results/2026-11-11/startup85k-1'])
evidence=root/'benchmarks/omb/results/2026-11-11/wal-sync-preparation'
code=(evidence/'probe-wal-sync.sh').read_bytes()
expected=json.loads((evidence/'verification.json').read_text())['probe_sha256']
assert hashlib.sha256(code).hexdigest()==expected
client=dict(host='192.9.149.246',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-client-known-hosts'))
ssh(client,['python3','-c',"import fcntl,subprocess; f=open('/home/ubuntu/omb-client-workload.lock','w'); fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB); assert subprocess.run(['pgrep','-x','java'],capture_output=True).returncode==1"],capture_output=True,check=True)
unit='omb-wal-sync-1.service'
state=dict(phase='installation-requested',unit=unit,sha256=expected)
with marker.open('x') as f:json.dump(state,f,indent=2)
def save():marker.write_text(json.dumps(state,indent=2)+'\n')
installer="""import fcntl,hashlib,pathlib,subprocess,sys
with open('/home/ubuntu/omb-pair.lock','w') as lock:
 fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
 assert not subprocess.check_output(['sudo','docker','ps','-q'],text=True).strip()
 assert subprocess.run(['pgrep','-x','java'],capture_output=True).returncode==1
 data=sys.stdin.buffer.read(65537);assert len(data)<=65536 and hashlib.sha256(data).hexdigest()==sys.argv[1]
 p=pathlib.Path('/home/ubuntu/wal-sync-probe-1.sh')
 with p.open('xb') as f:f.write(data)
 subprocess.run(['bash','-n',str(p)],check=True)
 print(hashlib.sha256(p.read_bytes()).hexdigest())
"""
r=ssh(server,['python3','-c',installer,expected],input=code,capture_output=True,check=True)
assert r.stdout.decode().strip()==expected
state['phase']='launch-requested';save()
ssh(server,['sudo','systemd-run','--unit='+unit,'--uid=ubuntu','--property=RuntimeMaxSec=360','--property=RemainAfterExit=yes','--property=AllowedCPUs=2,3','--property=MemoryMax=128M','/bin/bash','/home/ubuntu/wal-sync-probe-1.sh','1'],check=True)
r=ssh(server,['systemctl','show',unit,'-p','InvocationID'],text=True,capture_output=True,check=True)
invocation=r.stdout.strip().split('=',1)[1];assert len(invocation)==32
state.update(phase='observing',invocation=invocation);save()
deadline=time.monotonic()+500
while True:
 status=service(server,unit,invocation)
 print(datetime.datetime.now(datetime.timezone.utc).isoformat(),status,flush=True)
 if status['MainPID']=='0':
  assert status['SubState']=='exited' and status['Result']=='success' and status['ExecMainStatus']=='0',status
  break
 if time.monotonic()>deadline:raise TimeoutError('probe observer expired; original job unchanged')
 time.sleep(15)
reader="""from pathlib import Path
import json
p=Path('/home/ubuntu/results/wal-sync-1')
assert (p/'complete.txt').is_file()
names=['image.txt','volume-profile.json','host.txt','started.txt','wal-filesystem.txt','probe-filesystem.txt','scope.txt','container-id.txt','probe.log','complete.txt']
result={}
for name in names:
 f=p/name;assert f.is_file() and not f.is_symlink() and f.stat().st_size<1024*1024
 result[name]=f.read_text()
print(json.dumps(result))
"""
r=ssh(server,['python3','-c',reader],capture_output=True,text=True,check=True)
files=json.loads(r.stdout)
assert files['wal-filesystem.txt'].split()[0]==files['probe-filesystem.txt'].split()[0]
assert files['image.txt'].strip()=='sha256:6821d31236114005fd88bc092f63721b540538169b8f048e09771ed68e24da19'
out=root/'benchmarks/omb/results/2026-11-11/wal-sync-1';out.mkdir(exist_ok=False)
for name,value in files.items():assert Path(name).name==name;(out/name).write_text(value)
(out/'service.json').write_text(json.dumps(status,indent=2)+'\n')
state.update(phase='complete',status=status,local_results=str(out));save()
print(files['probe.log'],flush=True)
