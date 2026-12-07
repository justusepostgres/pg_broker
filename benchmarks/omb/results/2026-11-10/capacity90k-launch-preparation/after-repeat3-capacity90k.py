"""Observe exact trial 3, require verified collection, then archive and run 90k once."""
from pathlib import Path
import sys,json,time,subprocess,datetime
sys.path.insert(0,'benchmarks/omb')
from read_only_collection import service
root=Path.cwd()
server=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
marker=root/'.dev/omb-cloud-jdk21-85k3.json'
initial=json.loads(marker.read_text())
assert initial['pair_invocation']=='b765fa4355294a9dac37c77e34143578'
assert initial['controller_invocation']=='16d7700c134842019ddf73e233ecdeb0'
assert not (root/'.dev/omb-archive-jdk21-85k1.json').exists()
assert not (root/'.dev/omb-cloud-capacity90k1.json').exists()
deadline=time.monotonic()+5400
while True:
 state=service(server,'omb-cloud-pair-018-jdk21-85k-3.service',initial['pair_invocation'])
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
subprocess.run([sys.executable,'.dev/start-omb-archive-jdk21-85k1.py'],check=True)
subprocess.run([sys.executable,'.dev/after-archive-capacity90k1.py'],check=True)
