from pathlib import Path
import json,sys,base64
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
from read_only_collection import service
root=Path.cwd();out=Path(__file__).resolve().parent
marker=root/'.dev/omb-spiplan018-runtime-errors-default.json';info=json.loads(marker.read_text())
state=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
s=service(state,info['unit'],info['invocation']);print(json.dumps(s),flush=True)
assert s['MainPID']=='0','original invocation still running; observe, never relaunch'
program='''from pathlib import Path
import json,base64
p=Path('/home/ubuntu/spiplan018-runtime-errors-default')
names=['tests.log','after-restart-tests.log','dependencies.log','installed-dependencies.txt','settings.txt','library.sha256','library-after-restart.sha256','durability-after-restart.txt','offsets-before.txt','offsets-after.txt','restart.txt','complete','postgres.log','test-image.txt','.dev/test-gateway.log']
result={}
for name in names:
 f=p/name
 if f.is_file():
  assert f.stat().st_size<2*1024*1024
  result[name]=base64.b64encode(f.read_bytes()).decode()
print(json.dumps(result))
'''
r=ssh(state,['python3','-c',program],capture_output=True,check=True)
for name,data in json.loads(r.stdout).items():
 target=out/name;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(base64.b64decode(data))
info.update(phase='failed',status=s)
if s['SubState']=='exited' and s['Result']=='success' and s['ExecMainStatus']=='0':
 assert (out/'complete').exists()
 assert '9 passed' in (out/'tests.log').read_text()
 assert '6 passed' in (out/'after-restart-tests.log').read_text()
 assert (out/'offsets-before.txt').read_bytes()==(out/'offsets-after.txt').read_bytes()
 assert (out/'library.sha256').read_bytes()==(out/'library-after-restart.sha256').read_bytes()
 assert (out/'library.sha256').read_text().split()[0]=='6cb0bce459ca32035f45105e6d974df2574258696088a51307ec5634c2ddc7d3'
 assert (out/'durability-after-restart.txt').read_text().strip()=='on|on|on|fdatasync'
 info.update(phase='verified',tests=9,repeated_after_restart=6,scope='Linux release correctness and database restart verification; no performance claim')
marker.write_text(json.dumps(info,indent=2)+'\n');(out/'result.json').write_text(json.dumps(info,indent=2)+'\n');print(json.dumps(info,indent=2))
assert info['phase']=='verified','runtime check failed; retained logs'
