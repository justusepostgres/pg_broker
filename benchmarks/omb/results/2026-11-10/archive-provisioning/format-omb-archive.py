from pathlib import Path
import json,sys
sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
root=Path.cwd();a=json.loads((root/'.dev/oci-omb-archive-attachment-observed.json').read_text())
assert a['lifecycle-state']=='ATTACHED' and a['device']=='/dev/oracleoci/oraclevdb'
assert a['volume-id']==json.loads((root/'.dev/oci-omb-archive-volume-20261110.json').read_text())['volume']['id']
marker=root/'.dev/oci-omb-archive-format.json';assert not marker.exists()
marker.write_text(json.dumps(dict(phase='format-requested',attachment_id=a['id'],volume_id=a['volume-id']),indent=2)+'\n')
program=r'''import fcntl,json,subprocess,os
from pathlib import Path
def run(*args):return subprocess.check_output(args,text=True).strip()
with open('/home/ubuntu/omb-pair.lock','a') as lock:
 fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
 assert not run('docker','ps','-q')
 assert subprocess.run(['pgrep','-x','java'],capture_output=True).returncode==1
 device=Path('/dev/oracleoci/oraclevdb');assert str(device.resolve())=='/dev/sdb'
 nodes=json.loads(run('lsblk','-J','-b','-o','PATH,SIZE,TYPE,FSTYPE,MOUNTPOINTS,UUID',str(device)))['blockdevices']
 assert len(nodes)==1;node=nodes[0]
 assert node['size']==512*1024**3 and node['type']=='disk' and not node.get('fstype') and not node.get('uuid') and not node.get('children') and not any(node.get('mountpoints') or [])
 assert not run('wipefs','--no-act',str(device))
 target=Path('/mnt/omb-archive');assert not target.exists()
 evidence=Path('/home/ubuntu/results/omb-archive-setup');evidence.mkdir(exist_ok=False)
 (evidence/'before.json').write_text(json.dumps(node,indent=2)+'\n')
 with (evidence/'mkfs.log').open('w') as log:subprocess.run(['mkfs.ext4','-m','0','-L','omb-archive','-E','lazy_itable_init=0,lazy_journal_init=0',str(device)],check=True,stdout=log,stderr=subprocess.STDOUT)
 uuid=run('blkid','-s','UUID','-o','value',str(device));assert uuid
 target.mkdir()
 fstab=Path('/etc/fstab');original=fstab.read_text();assert '/mnt/omb-archive' not in original
 (evidence/'fstab.before').write_text(original)
 replacement=Path('/etc/fstab.omb-archive-incoming');assert not replacement.exists()
 replacement.write_text(original.rstrip()+'\nUUID='+uuid+' /mnt/omb-archive ext4 defaults,_netdev,nofail 0 2\n');replacement.chmod(fstab.stat().st_mode & 0o777)
 with replacement.open('rb') as f:os.fsync(f.fileno())
 replacement.replace(fstab)
 subprocess.run(['systemctl','daemon-reload'],check=True)
 subprocess.run(['mount',str(target)],check=True)
 assert run('findmnt','-n','-o','UUID','--target',str(target))==uuid
 result=dict(uuid=uuid,device=str(device),mount=str(target),bytes=node['size'],phase='mounted')
 (evidence/'mounted.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result))
'''
server=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
r=ssh(server,['sudo','python3','-c',program],capture_output=True,text=True,check=True)
result=json.loads(r.stdout);marker.write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result,indent=2))
