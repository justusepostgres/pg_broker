"""Deploy one validated append-plan variant after archive and runtime gates."""
from pathlib import Path
import sys,json,hashlib,tarfile,io
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
from read_only_collection import service
from compare import compare
root=Path.cwd();base=root/'benchmarks/omb/results/2026-11-10'
label='018-capacity110k-default-1';unit='omb-cloud-controller-capacity110k-default-1.service'
marker=root/'.dev/omb-cloud-capacity110k-default1.json';assert not marker.exists(), 'prior intent exists; inspect rather than replay'
binary='9130352c6bdd0a78321ce4bbea5ea4badb9714f23222f2abfab86b433c6bf43e'
server=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
archive=json.loads((root/'.dev/omb-archive-jdk21-85k3.json').read_text());assert archive['phase']=='complete'
checks=[(archive['unit'],archive['invocation'])]
for filename in ('omb-spiplan018-runtime-errors-cached.json','omb-spiplan018-runtime-errors-default.json'):
 runtime=json.loads((root/'.dev'/filename).read_text());assert runtime['phase']=='verified'
 checks.append((runtime['unit'],runtime['invocation']))
previous={'pair_invocation':archive['invocation']}
previous=json.loads((root/'.dev/omb-cloud-spiplan-cached85k3.json').read_text());assert previous['pair_phase']=='complete'
checks.extend([(previous['unit'],previous['controller_invocation']),('omb-cloud-pair-018-spiplan-cached85k-3.service',previous['pair_invocation'])])
import importlib.util
series_path=root/'benchmarks/omb/results/2026-11-11/spi-plan-benchmark-preparation/compare-series.py'
assert hashlib.sha256(series_path.read_bytes()).hexdigest()=='9366f43e5ff4380b0c469762ae72013aafe129aa6070fdff622ceda40d02ecda'
spec=importlib.util.spec_from_file_location('diagnostic_series',series_path)
series_module=importlib.util.module_from_spec(spec);spec.loader.exec_module(series_module)
series_report=series_module.series(root/'benchmarks/omb/results/2026-11-11',3)
for trial in series_report['pairs']:
 for side in ('reference','candidate'):
  assert trial['comparison'][side]['publish_error_msg_s_max']==0, 'diagnostic publish errors require investigation'
for name,invocation in checks:
 status=service(server,name,invocation)
 assert status['MainPID']=='0' and status['SubState']=='exited' and status['Result']=='success' and status['ExecMainStatus']=='0'
evidence=root/'benchmarks/omb/results/2026-11-11/spi-plan-matched-deployment'
manifest=json.loads((evidence/'manifest.json').read_text());assert manifest['binary_sha256']==binary
hashes=manifest['hashes'];bundle=(root/'.dev/spi-plan-matched-deployment.tar.gz').read_bytes();digest=hashlib.sha256(bundle).hexdigest()
assert digest==json.loads((evidence/'bundle.json').read_text())['sha256']
with tarfile.open(fileobj=io.BytesIO(bundle),mode='r:gz') as archive:
 assert json.loads(archive.extractfile('manifest.json').read())==manifest
 for name,expected in hashes.items():
  assert hashlib.sha256((evidence/name).read_bytes()).hexdigest()==expected
  assert hashlib.sha256(archive.extractfile(name).read()).hexdigest()==expected
# Read-only space preflight precedes launch intent; installer rechecks under its lock.
ssh(server,['python3','-c',"import os; s=os.statvfs('/home/ubuntu'); assert s.f_bavail*s.f_frsize>150*1024**3, 'archive verified historical stores before deployment'"],capture_output=True,check=True)
info=dict(phase='installation-requested',label=label,unit=unit,order='kafka-first',manifest=manifest,bundle_sha256=digest,predecessor_invocation=previous['pair_invocation'])
with marker.open('x') as file:json.dump(info,file,indent=2)
def save():marker.write_text(json.dumps(info,indent=2)+'\n')
program='import sys,io,tarfile,pathlib,hashlib,json,fcntl,subprocess,os,shlex\nrole=sys.argv[2];assert role in (\'server\',\'client\')\nlock_path=\'/home/ubuntu/omb-pair.lock\' if role==\'server\' else \'/home/ubuntu/omb-client-workload.lock\'\nwith open(lock_path,\'w\') as lock:\n fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)\n assert subprocess.run([\'pgrep\',\'-x\',\'java\'],capture_output=True).returncode==1\n if role==\'server\':\n  assert not subprocess.check_output([\'sudo\',\'docker\',\'ps\',\'-q\'],text=True).strip()\n  subprocess.run([\'pidstat\',\'-V\'],check=True,capture_output=True)\n  profile=json.loads(pathlib.Path(\'/home/ubuntu/omb-volume-profile.json\').read_text());assert profile[\'size_in_gbs\']==1024 and profile[\'vpus_per_gb\']==10\n  assert os.statvfs(\'/home/ubuntu\').f_bavail*os.statvfs(\'/home/ubuntu\').f_frsize>150*1024**3\n  assert hashlib.sha256(pathlib.Path(\'/home/ubuntu/candidate-queryreset018/pg-broker-gateway\').read_bytes()).hexdigest()==\'9130352c6bdd0a78321ce4bbea5ea4badb9714f23222f2abfab86b433c6bf43e\'\n data=sys.stdin.buffer.read(2*1024*1024+1);assert len(data)<=2*1024*1024 and hashlib.sha256(data).hexdigest()==sys.argv[1]\n stage=pathlib.Path(\'/home/ubuntu/capacity110k-default-deploy-1\');stage.mkdir(mode=0o700,exist_ok=False)\n with tarfile.open(fileobj=io.BytesIO(data),mode=\'r:gz\') as archive:\n  members=archive.getmembers();assert len(members)<100 and sum(m.size for m in members)<2*1024*1024\n  for m in members:\n   parts=pathlib.PurePosixPath(m.name).parts\n   assert m.isfile() and not m.name.startswith(\'/\') and \'..\' not in parts\n   assert m.name==\'manifest.json\' or (len(parts)==2 and parts[0] in (\'controller\',\'client\',\'server\',\'sql\'))\n  archive.extractall(stage,filter=\'data\')\n manifest=json.loads((stage/\'manifest.json\').read_text());installed={}\n runtime=subprocess.run([\'/usr/lib/jvm/java-17-openjdk-arm64/bin/java\',\'-version\'],capture_output=True,text=True,check=True).stderr\n assert \'openjdk version \\"17.0.21.0.3\\"\' in runtime\n installed[\'java_version\']=runtime\n destinations={\'controller\':\'/home/ubuntu/omb-cloud-controller\',\'server\':\'/home/ubuntu/pg-broker/benchmarks/omb\',\'sql\':\'/home/ubuntu/pg-broker/crates/extension/sql\'} if role==\'server\' else {\'client\':\'/home/ubuntu/pg-broker/benchmarks/omb\'}\n for name,expected in manifest[\'hashes\'].items():\n  content=(stage/name).read_bytes();assert hashlib.sha256(content).hexdigest()==expected\n  prefix,filename=name.split(\'/\');assert pathlib.Path(filename).name==filename\n  if prefix not in destinations:continue\n  directory=pathlib.Path(destinations[prefix]);target=directory/filename;temporary=directory/(filename+\'.incoming-capacity110k-default1\')\n  with temporary.open(\'xb\') as f:f.write(content)\n  os.chmod(temporary,0o755 if filename.endswith(\'.sh\') else 0o644);temporary.replace(target)\n  installed[str(target)]=hashlib.sha256(target.read_bytes()).hexdigest()\n scripts=[\'oci-pair.sh\',\'client-workload.sh\',\'run.sh\'] if role==\'server\' else [\'client-workload.sh\',\'run.sh\']\n for script in scripts:subprocess.run([\'bash\',\'-n\',\'/home/ubuntu/pg-broker/benchmarks/omb/\'+script],check=True)\n if role==\'server\':\n  # Execute this same bounded installer on the authorized private load generator.\n  command=[\'python3\',\'-c\',sys.argv[3],sys.argv[1],\'client\']\n  result=subprocess.run([\'ssh\',\'-i\',\'/home/ubuntu/omb-cloud-controller/client-key\',\'-o\',\'UserKnownHostsFile=/home/ubuntu/omb-cloud-controller/known-hosts\',\'-o\',\'StrictHostKeyChecking=yes\',\'-o\',\'BatchMode=yes\',\'-o\',\'ConnectTimeout=10\',\'ubuntu@10.84.0.134\',shlex.join(command)],input=data,capture_output=True,timeout=120,check=True)\n  installed[\'client\']=json.loads(result.stdout)\n print(json.dumps(installed,indent=2))\n'
r=ssh(server,['python3','-c',program,digest,'server',program],input=bundle,capture_output=True,check=True)
(evidence/'capacity110k-default-1-installation.json').write_bytes(r.stdout)
info['phase']='launch-requested';save()
ssh(server,['sudo','systemd-run','--unit='+unit,'--uid=ubuntu','--property=RuntimeMaxSec=4300','--property=RemainAfterExit=yes','--property=AllowedCPUs=2,3','--property=MemoryMax=256M','/usr/bin/python3','-u','/home/ubuntu/omb-cloud-controller/cloud-controller.py',label,'--order','kafka-first','--rate','110k','--runner-sha256',hashes['server/oci-pair.sh'],'--volume-size-gib','1024','--candidate-pair','--append-plan-variant','default','--partition-guard-candidate','--bulk-commit-binary','/home/ubuntu/candidate-queryreset018/pg-broker-gateway','--bulk-commit-sha256',binary],check=True)
r=ssh(server,['systemctl','show',unit,'-p','InvocationID','-p','MainPID','-p','SubState','-p','Result','-p','ExecMainStatus'],text=True,capture_output=True,check=True)
observed=dict(line.split('=',1) for line in r.stdout.splitlines());assert observed['InvocationID']
info.update(phase='observing',controller_invocation=observed['InvocationID'],observed=observed);save()
(evidence/'capacity110k-default-1-launch.json').write_text(json.dumps(info,indent=2)+'\n')
(evidence/'SHA256SUMS').write_text(''.join(hashlib.sha256(p.read_bytes()).hexdigest()+'  '+str(p.relative_to(evidence))+'\n' for p in sorted(evidence.rglob('*')) if p.is_file() and p.name!='SHA256SUMS'))
print(json.dumps(info,indent=2))
