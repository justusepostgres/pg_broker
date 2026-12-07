from pathlib import Path
import sys,subprocess,json,time,tarfile,hashlib,datetime
sys.path.insert(0,str(Path('benchmarks/omb').resolve()))
from remote_client import ssh
from read_only_collection import service, download_completed
import uuid
from summarize import summarize
from measurement import verify_measurement

def compare(directories, verify_environment=True):
 assert len(directories)==1
 p=directories[0]
 expected=Path('benchmarks/omb/results/2026-11-11/spi-plan-deployment')
 manifest=json.loads((expected/'manifest.json').read_text())
 assert (p/'broker.json.workload.yaml').read_bytes()==(expected/'client/85k.yaml').read_bytes()
 assert (p/'order.txt').read_text().strip()=='broker-first'
 data=json.loads((p/'broker.json').read_text())
 assert data['workload']=='85k-1-topic-16-partitions-1kb'
 assert {k:data[k] for k in ('messageSize','topics','partitions','producersPerTopic','consumersPerTopic')}=={'messageSize':1024,'topics':1,'partitions':16,'producersPerTopic':1,'consumersPerTopic':1}
 for name,digest in manifest['hashes'].items():
  if name.startswith('sql/'):
   assert hashlib.sha256((p/name.split('/')[1]).read_bytes()).hexdigest()==digest
 assert not (p/'kafka.json').exists()
 assert (p/'sample-server.py').read_bytes()==(expected/'server/sample-server.py').read_bytes()
 client=p/'client-broker'
 placement=json.loads((p/'placement.json').read_text())
 assert placement=={'kind':'separate-client','server_host':'10.84.0.247'}
 assert (client/'bootstrap.txt').read_text().strip()=='10.84.0.247:9092'
 driver=(expected/'client/driver-rf1.yaml').read_text().replace('bootstrap.servers=localhost:9092','bootstrap.servers=10.84.0.247:9092')
 assert (p/'broker.json.driver.yaml').read_text()==driver
 assert (client/'heap.txt').read_text().strip()=='-Xms1G -Xmx1G'
 limits=dict(line.split('=',1) for line in (client/'limits.txt').read_text().splitlines())
 assert limits=={'RuntimeMaxUSec':'26min 40s','AllowedCPUs':'0-1','MemoryMax':'2147483648'}
 for suffix in ('','.log','.driver.yaml','.workload.yaml','.revision','.process.txt'):
  assert (client/f'result.json{suffix}').read_bytes()==(p/f'broker.json{suffix}').read_bytes()
 for actual, frozen in [('runner.sh','client/client-workload.sh'),('run.sh','client/run.sh'),('execute.py','client/execute.py'),('summarize.py','client/summarize.py')]:
  assert hashlib.sha256((client/actual).read_bytes()).hexdigest()==manifest['hashes'][frozen]
 assert (client/'tracked-changes.txt').read_text().strip()==''
 assert (client/'revision.txt').read_bytes()==(expected/'client/revision').read_bytes()
 assert (p/'broker.json.revision').read_bytes()==(expected/'client/revision').read_bytes()
 status=dict(line.split('=',1) for line in (client/'service-status.txt').read_text().splitlines())
 assert status['SubState']=='exited' and status['Result']=='success' and status['ExecMainStatus']=='0' and status['InvocationID']
 assert (client/'complete.txt').read_text().strip() and not (client/'preflight-complete.txt').exists()
 assert (client/'java.txt').read_text().splitlines()[0]=='openjdk version "17.0.21.0.3" 2026-10-24'
 assert json.loads((p/'instrumentation.json').read_text())['acceptance_run'] is False
 assert (p/'storage.txt').read_text().splitlines()==['0.1.18|on|on|on|t|t','16|t']
 assert (p/'timing-settings.txt').read_text().strip()=='on|on|all'
 assert (p/'commit-delay-settings.txt').read_text().strip()=='0|5'
 for name in ('before','after'):
  snapshot=json.loads((p/f'diagnostic-stats-{name}.json').read_text())
  assert snapshot['io_timing']==snapshot['wal_io_timing']=='on' and snapshot['track_functions']=='all'
  assert snapshot['commit_delay']=='0' and snapshot['commit_siblings']=='5'
 after=json.loads((p/'diagnostic-stats-after.json').read_text())
 assert any(f['schemaname']=='broker' and f['funcname']=='commit_many' and f['calls']>0 for f in after['functions'])
 assert (p/'gateway-sha256.txt').read_text().split()[0]=='9130352c6bdd0a78321ce4bbea5ea4badb9714f23222f2abfab86b433c6bf43e'
 assert hashlib.sha256((p/'runner.sh').read_bytes()).hexdigest()=='173a487627892f7cbd80621e5f3462d1ead4833d202633e53c32921b7e388201'
 sampling=json.loads((p/'sampling-complete.json').read_text())
 assert sampling['samples']>0 and sampling['sample_errors']==0,sampling
 measurement=verify_measurement(json.loads((p/'broker.json').read_text()),(p/'broker.json.log').read_text(),15,require_timing=True)
 from compare_commit_delay import inspect
 reviewed={name:manifest['hashes'][source] for name,source in [('runner.sh','server/oci-pair.sh'),('sample-server.py','server/sample-server.py')]}
 analysis,_,_=inspect(p,0,sources=reviewed,sql_version='0.1.18')
 from compare_append_plan import LIBRARIES
 assert (p/'append-plan-variant.txt').read_text().strip()=='default'
 for name in ('extension-binary.txt','extension-after-restart.txt'):
  assert (p/name).read_text().split()[0]==LIBRARIES['default']
 assert (p/'wal-settings-after-restart.txt').read_text().strip()=='off|on|16MB|fdatasync|on|on|on'

 return dict(scope='Instrumented broker-only diagnosis; no matched comparison or acceptance',result=summarize(p/'broker.json'),sampling=sampling,measurement=measurement,database_lifetime=analysis['database_lifetime'])

root=Path.cwd()
state=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
unit='omb-cloud-pair-018-spiplan-default85k-1.service'
invocation=sys.argv[1]
assert len(invocation)==32 and all(c in '0123456789abcdef' for c in invocation)
remote='/home/ubuntu/results/omb-pair-018-spiplan-default85k-1'
base=root/'benchmarks/omb/results/2026-11-11'
dest=base/'spiplan-default85k-1'
staging=base/'spiplan-default85k-1.incoming'
assert not dest.exists() and not staging.exists(), 'refusing to overwrite prior evidence'
deadline=time.monotonic()+3600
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
archive=root/('.dev/spiplan-default85k-1-'+uuid.uuid4().hex+'.tar.gz')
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
(base/'spiplan-default85k-1-comparison.json').write_text(json.dumps(report,indent=2,allow_nan=False)+'\n')
(dest/'SHA256SUMS.local').write_text(''.join(hashlib.sha256(p.read_bytes()).hexdigest()+'  '+str(p.relative_to(dest))+'\n' for p in sorted(dest.rglob('*')) if p.is_file() and p.name!='SHA256SUMS.local'))
p=root/'.dev/omb-cloud-spiplan-default85k1.json';d=json.loads(p.read_text());d.update(pair_phase='complete',completed_observed_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),local_results=str(dest),comparison=str(base/'spiplan-default85k-1-comparison.json'),pair_status=status)
p.write_text(json.dumps(d,indent=2)+'\n')
print(json.dumps(report,indent=2),flush=True)
