"""Observe exact trial 2, require verified collection, then archive and run trial 3 once."""
from pathlib import Path
import sys,json,time,subprocess,datetime
sys.path.insert(0,'benchmarks/omb')
from read_only_collection import service
root=Path.cwd()
server=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
marker=root/'.dev/omb-cloud-jdk21-85k2.json'
initial=json.loads(marker.read_text())
assert initial['pair_invocation']=='891c63d514904ec0a24bd5c99fee5154'
assert initial['controller_invocation']=='9604f942b0674b16abb48972c1c2d8bf'
assert not (root/'.dev/omb-archive-capacity85k2.json').exists()
assert not (root/'.dev/omb-cloud-jdk21-85k3.json').exists()
deadline=time.monotonic()+5400
while True:
 state=service(server,'omb-cloud-pair-018-jdk21-85k-2.service',initial['pair_invocation'])
 print(datetime.datetime.now(datetime.timezone.utc).isoformat(),state,flush=True)
 current=json.loads(marker.read_text())
 assert current['pair_invocation']==initial['pair_invocation']
 if state['MainPID']=='0':
  assert state['SubState']=='exited' and state['Result']=='success' and state['ExecMainStatus']=='0',state
  if current.get('pair_phase')=='complete':
   controller=service(server,initial['unit'],initial['controller_invocation'])
   if controller['MainPID']=='0':
    assert controller['SubState']=='exited' and controller['Result']=='success' and controller['ExecMainStatus']=='0'
    break
 if time.monotonic()>deadline:raise TimeoutError('observer expired; original job unchanged; inspect existing state before continuing')
 time.sleep(30)
# Never retry these mutations. Each launcher records exclusive intent before launch.
subprocess.run([sys.executable,'.dev/start-omb-archive-copy2.py'],check=True)
subprocess.run([sys.executable,'.dev/after-archive-repeat3.py'],check=True)
