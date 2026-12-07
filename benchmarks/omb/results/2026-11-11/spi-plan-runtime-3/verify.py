"""One isolated Linux runtime verification, with exact service fencing and cleanup."""
from pathlib import Path
import sys,subprocess,json,time,os,hashlib,socket
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
from read_only_collection import service
root=Path.cwd();evidence=root/'benchmarks/omb/results/2026-11-11/spi-plan-runtime-3'
marker=root/'.dev/omb-spiplan018-runtime-3.json';assert not marker.exists(),'Inspect existing invocation rather than replay'
state=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
build=json.loads((root/'.dev/omb-spiplan018-build.json').read_text());assert build['phase']=='build-complete'
s=service(state,build['unit'],build['invocation']);assert s['MainPID']=='0' and s['Result']=='success' and s['ExecMainStatus']=='0'
# Refuse to claim existing local listeners or overwrite test evidence.
for port in (55433,19092,19099):
 with socket.socket() as sock:sock.bind(('127.0.0.1',port))
script=(evidence/'serve.sh').read_bytes()
info=dict(phase='upload-requested',unit='omb-spiplan018-runtime-3.service',script_sha256=hashlib.sha256(script).hexdigest())
with marker.open('x') as f:json.dump(info,f,indent=2)
ssh(state,['bash','-c','set -e; set -o noclobber; cat > /home/ubuntu/serve-spiplan018-runtime-3.sh'],input=script,capture_output=True,check=True)
info['phase']='launch-requested';marker.write_text(json.dumps(info,indent=2)+'\n')
ssh(state,['sudo','systemd-run','--unit='+info['unit'],'--uid=ubuntu','--property=RuntimeMaxSec=900','--property=RemainAfterExit=yes','/bin/bash','/home/ubuntu/serve-spiplan018-runtime-3.sh'],capture_output=True,check=True)
r=ssh(state,['systemctl','show',info['unit'],'-p','InvocationID'],capture_output=True,text=True,check=True)
info.update(invocation=r.stdout.strip().split('=',1)[1],phase='observing');marker.write_text(json.dumps(info,indent=2)+'\n')
tunnel=None;passed=False
try:
 deadline=time.monotonic()+120
 while True:
  s=service(state,info['unit'],info['invocation']);assert s['MainPID']!='0',s
  if ssh(state,['test','-f','/home/ubuntu/spiplan018-runtime-3/ready'],capture_output=True).returncode==0:break
  assert time.monotonic()<deadline,'readiness timeout; no replacement launch'
  time.sleep(2)
 tunnel_log=(evidence/'tunnel.log').open('wb')
 tunnel=subprocess.Popen(['ssh','-N','-i',state['key'],'-o','UserKnownHostsFile='+state['known_hosts'],'-o','StrictHostKeyChecking=yes','-o','BatchMode=yes','-o','ExitOnForwardFailure=yes','-o','ConnectTimeout=10','-L','127.0.0.1:55433:127.0.0.1:55433','ubuntu@'+state['host']],stdout=tunnel_log,stderr=subprocess.STDOUT)
 for attempt in range(100):
  assert tunnel.poll() is None,'SSH tunnel exited'
  try:
   with socket.create_connection(('127.0.0.1',55433),.2):break
  except OSError:time.sleep(.1)
 else:raise TimeoutError('SSH tunnel readiness')
 env=dict(os.environ,DATABASE_URL='host=127.0.0.1 port=55433 user=postgres dbname=postgres',PG_BROKER_REQUIRE_LZ4='1',PG_BROKER_TEST_SPI_PLAN_CACHE='1',PG_BROKER_TEST_GATEWAY_START_TIMEOUT_SECONDS='30')
 tests=['tests/test_spi_plan_cache.py','tests/test_binary_append.py','tests/test_wire.py::test_produce_batch_database_failure_rolls_back_every_partition','tests/test_wire.py::test_produce_batch_uses_one_transaction_and_canonical_lock_order','tests/test_transaction_settings.py']
 with (evidence/'tests.log').open('wb') as log:
  result=subprocess.run([str(root/'.venv/bin/pytest'),'-q',*tests],env=env,stdout=log,stderr=subprocess.STDOUT,timeout=300)
 assert result.returncode==0,'runtime tests failed; see tests.log'
 # Test data survives a real database process restart; fresh backend plans are recreated.
 query="SELECT topic,partition,next_offset FROM broker.partitions ORDER BY topic,partition"
 before=ssh(state,['sudo','docker','exec','omb-spiplan018-runtime-3','psql','-U','postgres','-Atc',query],capture_output=True,check=True).stdout
 (evidence/'offsets-before.txt').write_bytes(before)
 ssh(state,['sudo','docker','restart','-t','20','omb-spiplan018-runtime-3'],capture_output=True,check=True)
 for attempt in range(30):
  r=ssh(state,['sudo','docker','exec','omb-spiplan018-runtime-3','pg_isready','-U','postgres'],capture_output=True)
  if r.returncode==0:break
  time.sleep(1)
 else:raise TimeoutError('database restart')
 after=ssh(state,['sudo','docker','exec','omb-spiplan018-runtime-3','psql','-U','postgres','-Atc',query],capture_output=True,check=True).stdout
 (evidence/'offsets-after.txt').write_bytes(after);assert before==after and before
 with (evidence/'after-restart-tests.log').open('wb') as log:
  result=subprocess.run([str(root/'.venv/bin/pytest'),'-q','tests/test_spi_plan_cache.py','tests/test_binary_append.py'],env=env,stdout=log,stderr=subprocess.STDOUT,timeout=180)
 assert result.returncode==0,'post-restart tests failed'
 for name in ('settings.txt','library.sha256'):
  r=ssh(state,['cat','/home/ubuntu/spiplan018-runtime-3/'+name],capture_output=True,check=True);(evidence/name).write_bytes(r.stdout)
 r=ssh(state,['sudo','docker','exec','omb-spiplan018-runtime-3','sha256sum','/opt/pgsql/lib/pg_broker.so'],capture_output=True,check=True)
 (evidence/'library-after-restart.sha256').write_bytes(r.stdout)
 assert r.stdout.split()[0].decode()=='54980f7a3ceab591e9bfd3eda0c040b6fc26bb6e20096237d341192c8272fa3f'
 ssh(state,['touch','/home/ubuntu/spiplan018-runtime-3/done'],capture_output=True,check=True)
 passed=True
finally:
 if tunnel:
  tunnel.terminate();tunnel.wait(timeout=15);tunnel_log.close()
 # Stop only our exact invocation on a failed validation, never an unrelated service.
 s=service(state,info['unit'],info['invocation'])
 if not passed and s['MainPID']!='0':
  ssh(state,['sudo','systemctl','stop',info['unit']],capture_output=True,check=True)
  s=service(state,info['unit'],info['invocation'])
 if passed:
  for attempt in range(20):
   s=service(state,info['unit'],info['invocation'])
   if s['MainPID']=='0':break
   time.sleep(2)
  assert s['MainPID']=='0' and s['Result']=='success' and s['ExecMainStatus']=='0',s
 info.update(phase='verified' if passed else 'failed',status=s)
 marker.write_text(json.dumps(info,indent=2)+'\n');(evidence/'result.json').write_text(json.dumps(info,indent=2)+'\n')
print(json.dumps(info,indent=2))
