"""Read bounded existing logs only; this is incomplete diagnostic evidence."""
from concurrent.futures import ThreadPoolExecutor
import base64
import hashlib
import json
from pathlib import Path
import sys

sys.path.insert(0,'benchmarks/omb')
from remote_client import ssh
from read_only_collection import service

root=Path.cwd()
out=root/'benchmarks/omb/results/2026-11-11/spiplan-cached85k-3-interim'
out.mkdir(exist_ok=False)
program='''import base64,datetime,json,pathlib,sys
root=pathlib.Path(sys.argv[1]);result={}
for name in json.loads(sys.argv[2]):
 p=root/name
 with p.open('rb') as f:data=f.read(8*1024*1024+1)
 assert len(data)<=8*1024*1024
 result[name]=base64.b64encode(data).decode()
print(json.dumps(dict(captured_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),files=result)))
'''


def capture(role,host,known,unit,invocation,directory,names):
    state=dict(host=host,key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev'/known))
    before=service(state,unit,invocation)
    command=['python3','-c',program,directory,json.dumps(names)]
    if role=='server':command=['taskset','-c','2,3']+command
    result=ssh(state,command,capture_output=True,check=True)
    data=json.loads(result.stdout)
    after=service(state,unit,invocation)
    folder=out/role;folder.mkdir()
    hashes={}
    for name,encoded in data.pop('files').items():
        content=base64.b64decode(encoded)
        (folder/name).write_bytes(content)
        hashes[name]=hashlib.sha256(content).hexdigest()
    data.update(unit=unit,invocation=invocation,before=before,after=after,hashes=hashes,
                scope='Bounded read of existing files during a live diagnostic. Incomplete, not acceptance.')
    (folder/'capture.json').write_text(json.dumps(data,indent=2)+'\n')
    return role,data['captured_utc']


jobs=[('server','170.9.24.220','oci-omb-known-hosts','omb-cloud-pair-018-spiplan-cached85k-3.service',
       '97ce7b1b911e429ba5e72c5b5cf12269','/home/ubuntu/results/omb-pair-018-spiplan-cached85k-3',
       ['samples.jsonl','diagnostic-stats-before.json']),
      ('client','192.9.149.246','oci-omb-client-known-hosts','omb-client-018-spiplan-cached85k-3-broker.service',
       '68a8707054fd432eb71f35c646b46de9','/home/ubuntu/results/omb-client-018-spiplan-cached85k-3-broker',
       ['result.json.log'])]
with ThreadPoolExecutor(max_workers=2) as executor:
    futures=[executor.submit(capture,*job) for job in jobs]
    for future in futures:print(future.result(),flush=True)
