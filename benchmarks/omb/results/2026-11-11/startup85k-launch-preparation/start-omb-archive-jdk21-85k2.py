from pathlib import Path
import json,hashlib,sys
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
root=Path.cwd();marker=root/'.dev/omb-archive-jdk21-85k2.json';assert not marker.exists()
mount=json.loads((root/'.dev/oci-omb-archive-format.json').read_text());assert mount['phase']=='mounted'
server=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
source=(root/'benchmarks/omb/archive_kafka_store.py').read_bytes();digest=hashlib.sha256(source).hexdigest();remote='/root/omb-archive-'+digest+'.py'
from read_only_collection import service
previous=json.loads((root/'.dev/omb-cloud-capacity90k1.json').read_text())
assert previous['pair_phase']=='complete', '90k pair must be collected before archival'
for unit,invocation in [(previous['unit'],previous['controller_invocation']),('omb-cloud-pair-018-capacity90k-1.service',previous['pair_invocation'])]:
 observed=service(server,unit,invocation)
 assert observed['MainPID']=='0' and observed['SubState']=='exited' and observed['Result']=='success' and observed['ExecMainStatus']=='0'
from compare import compare
base=root/'benchmarks/omb/results/2026-11-10'
trials=[]
for directory in (base/'capacity90k-1',base/'jdk21-85k-2'):
 report=compare([directory],verify_environment=True,expected_sql_version='0.1.18',expected_gateway_sha256='9130352c6bdd0a78321ce4bbea5ea4badb9714f23222f2abfab86b433c6bf43e')
 assert report['trial_count']==1
 trials.extend(report['trials'])
for trial in trials:
 for system in ('kafka','broker'):assert trial['results'][system]['measurement']['timing_verified']
state=dict(phase='verification-requested',unit='omb-archive-jdk21-85k-2.service',source_sha256=digest,remote_code=remote,archive_uuid=mount['uuid'],label='018-jdk21-85k-2',original_pair_invocation='891c63d514904ec0a24bd5c99fee5154')
with marker.open('x') as file:json.dump(state,file,indent=2)
# Reuse the already reviewed, root-owned tool; verify it rather than reinstalling.
r=ssh(server,['sudo','sha256sum',remote],capture_output=True,text=True,check=True)
assert r.stdout.split()[0]==digest
state['phase']='launch-requested';marker.write_text(json.dumps(state,indent=2)+'\n')
ssh(server,['sudo','systemd-run','--unit='+state['unit'],'--property=RuntimeMaxSec=7200','--property=RemainAfterExit=yes','--property=MemoryMax=1G','/usr/bin/python3',remote,state['label'],'--invocation',state['original_pair_invocation'],'--archive-uuid',mount['uuid'],'--reclaim'],capture_output=True,check=True)
r=ssh(server,['systemctl','show',state['unit'],'-p','InvocationID','-p','MainPID','-p','SubState','-p','Result','-p','ExecMainStatus'],capture_output=True,text=True,check=True)
observed=dict(line.split('=',1) for line in r.stdout.splitlines());assert observed['InvocationID']
state.update(phase='observing',invocation=observed['InvocationID'],observed=observed);marker.write_text(json.dumps(state,indent=2)+'\n');print(json.dumps(state,indent=2))
