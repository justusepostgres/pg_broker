from pathlib import Path
import sys,subprocess,json,time,tarfile,hashlib,datetime
sys.path.insert(0,str(Path('benchmarks/omb').resolve()))
from remote_client import ssh
from read_only_collection import service, download_completed
import uuid
from summarize import summarize
from measurement import verify_measurement

from compare import compare as compare_pair

def compare(directories, verify_environment=True):
 assert len(directories)==1
 p=directories[0]
 expected=Path('benchmarks/omb/results/2026-11-11/spi-plan-matched-deployment')
 manifest=json.loads((expected/'manifest.json').read_text())
 assert hashlib.sha256((p/'runner.sh').read_bytes()).hexdigest()==manifest['hashes']['server/oci-pair.sh']
 assert not (p/'instrumentation.json').exists() and not (p/'samples.jsonl').exists()
 for system in ('kafka','broker'):
  assert (p/f'{system}.json.workload.yaml').read_bytes()==(expected/'client/110k.yaml').read_bytes()
  verify_measurement(json.loads((p/f'{system}.json').read_text()),(p/f'{system}.json.log').read_text(),15,require_timing=True)
 assert (p/'order.txt').read_text().strip()=='kafka-first'
 assert (p/'append-plan-variant.txt').read_text().strip()=='default'
 assert (p/'java.txt').read_text().splitlines()[0]=='openjdk version "17.0.21.0.3" 2026-10-24'
 for name,digest in manifest['hashes'].items():
  if name.startswith('sql/'):
   assert hashlib.sha256((p/name.split('/')[1]).read_bytes()).hexdigest()==digest
 for system,port in [('kafka',19092),('broker',9092)]:
  client=p/('client-'+system)
  assert (p/f'{system}.json.revision').read_bytes()==(expected/'client/revision').read_bytes()
  driver=(expected/'client/driver-rf1.yaml').read_text().replace('bootstrap.servers=localhost:9092',f'bootstrap.servers=10.84.0.247:{port}')
  assert (p/f'{system}.json.driver.yaml').read_text()==driver
  for actual,source in [('runner.sh','client-workload.sh'),('run.sh','run.sh'),('execute.py','execute.py'),('summarize.py','summarize.py')]:
   assert hashlib.sha256((client/actual).read_bytes()).hexdigest()==manifest['hashes']['client/'+source]
 return compare_pair(directories,verify_environment=True,expected_sql_version='0.1.18',
                     expected_gateway_sha256='9130352c6bdd0a78321ce4bbea5ea4badb9714f23222f2abfab86b433c6bf43e',
                     expected_extension_sha256='6cb0bce459ca32035f45105e6d974df2574258696088a51307ec5634c2ddc7d3')

root=Path.cwd()
state=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
unit='omb-cloud-pair-018-capacity110k-default-1.service'
invocation=sys.argv[1]
assert len(invocation)==32 and all(c in '0123456789abcdef' for c in invocation)
remote='/home/ubuntu/results/omb-pair-018-capacity110k-default-1'
base=root/'benchmarks/omb/results/2026-11-11'
dest=base/'capacity110k-default-1'
staging=base/'capacity110k-default-1.incoming'
assert not dest.exists() and not staging.exists(), 'refusing to overwrite prior evidence'
deadline=time.monotonic()+5000
while True:
 status=service(state,unit,invocation)
 observed_text='\n'.join(k+'='+v for k,v in status.items())+'\n'
 assert status.get('InvocationID')==invocation, status
 print(datetime.datetime.now(datetime.timezone.utc).isoformat(),status,flush=True)
 if status.get('MainPID')=='0' and status.get('SubState') in ('exited','dead','failed'):
  assert status.get('Result')=='success' and status.get('ExecMainStatus')=='0',status
  break
 if time.monotonic()>=deadline:
  raise TimeoutError('observation budget expired; original server job was not stopped')
 time.sleep(30)
archive=root/('.dev/capacity110k-default1-'+uuid.uuid4().hex+'.tar.gz')
download_completed(state,unit,invocation,remote,archive)
with tarfile.open(archive,'r:gz') as bundle:
 members=bundle.getmembers()
 assert len(members)<=1000 and sum(m.size for m in members)<=256*1024*1024
 for member in members:
  assert not Path(member.name).is_absolute() and '..' not in Path(member.name).parts
  assert member.isfile() or member.isdir()
 bundle.extractall(staging,filter='data')
(staging/'pair-service-status.txt').write_text(observed_text)
# Full verification runs before publishing the completed local evidence.
compare([staging],verify_environment=True)
staging.rename(dest)
report=compare([dest],verify_environment=True)
(base/'capacity110k-default-1-comparison.json').write_text(json.dumps(report,indent=2,allow_nan=False)+'\n')
(dest/'SHA256SUMS.local').write_text(''.join(hashlib.sha256(p.read_bytes()).hexdigest()+'  '+str(p.relative_to(dest))+'\n' for p in sorted(dest.rglob('*')) if p.is_file() and p.name!='SHA256SUMS.local'))
p=root/'.dev/omb-cloud-capacity110k-default1.json';d=json.loads(p.read_text());d.update(pair_phase='complete',completed_observed_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),local_results=str(dest),comparison=str(base/'capacity110k-default-1-comparison.json'),pair_status=status)
p.write_text(json.dumps(d,indent=2)+'\n')
print(json.dumps(report,indent=2),flush=True)
