from pathlib import Path
import json,sys,subprocess,datetime
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
from read_only_collection import service
root=Path.cwd();marker=root/'.dev/oci-omb-archive-attachment.json'
assert not marker.exists(), 'attachment already requested: inspect original handle instead of replaying'
previous=json.loads((root/'.dev/omb-cloud-jdk21-85k1.json').read_text())
assert previous['pair_phase']=='complete', 'wait for the original completed/verified pair'
server=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
status=service(server,'omb-cloud-pair-018-jdk21-85k-1.service','a08fd45b97b441af8b872bb6175a3967')
assert status['MainPID']=='0' and status['SubState']=='exited' and status['Result']=='success' and status['ExecMainStatus']=='0',status
ssh(server,['bash','-c','exec 9>/home/ubuntu/omb-pair.lock; flock -n 9; test -z "$(sudo docker ps -q)"; ! pgrep -x java'],capture_output=True,check=True)
volume=json.loads((root/'.dev/oci-omb-archive-volume-20261110.json').read_text())['volume']['id']
instance=json.loads((root/'.dev/oci-omb-resources.json').read_text())['instance_1']
r=subprocess.run(['oci','bv','volume','get','--volume-id',volume],capture_output=True,text=True,check=True)
v=json.loads(r.stdout)['data'];assert v['lifecycle-state']=='AVAILABLE' and v['size-in-gbs']==512 and v['vpus-per-gb']==0
state=dict(phase='attach-requested',volume=volume,instance=instance,device='/dev/oracleoci/oraclevdb',utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),predecessor=status)
with marker.open('x') as f:json.dump(state,f,indent=2)
r=subprocess.run(['oci','compute','volume-attachment','attach','--instance-id',instance,'--volume-id',volume,'--type','paravirtualized','--device',state['device'],'--display-name','pg-broker-omb-archive-20261110'],capture_output=True,text=True)
(root/'.dev/oci-omb-archive-attachment-response.json').write_text(r.stdout)
if r.returncode:raise RuntimeError(r.stderr)
state.update(phase='attaching',attachment=json.loads(r.stdout)['data'])
marker.write_text(json.dumps(state,indent=2)+'\n');print(json.dumps(state,indent=2))
