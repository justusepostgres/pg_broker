from pathlib import Path
import json,hashlib,tarfile,ast,shutil
root=Path.cwd(); base=root/'benchmarks/omb/results/2026-11-11'
old=base/'startup-diagnostic-deployment'; new=base/'wal-sync-deployment'
m=json.loads((old/'manifest.json').read_text())
for name,digest in m['hashes'].items():
 source=old/name
 assert hashlib.sha256(source.read_bytes()).hexdigest()==digest
 target=new/name;target.parent.mkdir(parents=True,exist_ok=True)
 target.write_bytes(source.read_bytes())
for name,source in [('controller/cloud-controller.py','cloud-controller.py'),('server/oci-pair.sh','oci-pair.sh')]:
 target=new/name;target.write_bytes((root/'benchmarks/omb'/source).read_bytes())
 m['hashes'][name]=hashlib.sha256(target.read_bytes()).hexdigest()
m['scope']='Prepared open_datasync diagnostic at 85k, same SQL18/binary/client/sampler as startup85k-1. Durability on, commit_delay zero; not acceptance evidence.'
m['preconditions'][0]='Completed verified startup85k-1 diagnostic and WAL filesystem probe; no concurrent workloads'
(new/'manifest.json').write_text(json.dumps(m,indent=2)+'\n')
bundle=root/'.dev/wal-sync-deployment.tar.gz'
with tarfile.open(bundle,'w:gz') as t:
 for name in ['manifest.json',*m['hashes']]:t.add(new/name,arcname=name)
(new/'bundle.json').write_text(json.dumps(dict(sha256=hashlib.sha256(bundle.read_bytes()).hexdigest(),bytes=bundle.stat().st_size),indent=2)+'\n')
templates=base/'startup85k-launch-preparation'
launch=(templates/'deploy-startup85k1.py').read_text()
start=launch.index('report=compare(');end=launch.index('server=dict',start)
launch=launch[:start]+'''# Revalidate the completed baseline with its original strict collector.
import ast
source=(root/'benchmarks/omb/results/2026-11-11/startup85k-launch-preparation/collect-cloud-startup85k1.py').read_text()
tree=ast.parse(source)
nodes=[n for n in tree.body if isinstance(n,(ast.Import,ast.ImportFrom,ast.FunctionDef))]
namespace={}
exec(compile(ast.Module(body=nodes,type_ignores=[]),'<baseline-verifier>','exec'),namespace)
namespace['compare']([root/'benchmarks/omb/results/2026-11-11/startup85k-1'])
probe=json.loads((root/'.dev/omb-wal-sync1.json').read_text());assert probe['phase']=='complete'
'''+launch[end:]
# Replace only launch identities, not predecessor verification identities.
launch=launch.replace("previous=json.loads((root/'.dev/omb-cloud-capacity90k1.json')", "previous=json.loads((root/'.dev/omb-cloud-startup85k1.json')")
launch=launch.replace("('omb-cloud-pair-018-capacity90k-1.service',previous['pair_invocation'])", "('omb-cloud-pair-018-startup85k-1.service',previous['pair_invocation']), (probe['unit'],probe['invocation'])")
launch=launch.replace("label='018-startup85k-1';unit='omb-cloud-controller-startup85k-1.service'", "label='018-walsync85k-1';unit='omb-cloud-controller-walsync85k-1.service'")
launch=launch.replace("marker=root/'.dev/omb-cloud-startup85k1.json'", "marker=root/'.dev/omb-cloud-walsync85k1.json'")
launch=launch.replace('startup-diagnostic-deployment','wal-sync-deployment').replace('startup-diagnostic-deploy-1','wal-sync-deploy-1').replace('incoming-startupdiag1','incoming-walsync1')
launch=launch.replace("'startup85k-1-installation.json'","'walsync85k-1-installation.json'").replace("'startup85k-1-launch.json'","'walsync85k-1-launch.json'")
launch=launch.replace("'--diagnostic-timing','--partition-guard-candidate'", "'--diagnostic-timing','--wal-sync-method','open_datasync','--partition-guard-candidate'")
launch=launch.replace('Deploy the frozen 85k diagnostic only after the verified 90k pair and idle-host gates.', 'Deploy the WAL sync variant after verified baseline, filesystem probe and idle-host gates.')
ast.parse(launch);(new/'deploy-walsync85k1.py').write_text(launch)
collect=(templates/'collect-cloud-startup85k1.py').read_text().replace('startup-diagnostic-deployment','wal-sync-deployment').replace('startup85k','walsync85k')
collect=collect.replace('9111fc989cb6513e81b59dfe8cc45f25d8fb45dbda11da3d0f38731163f3ccd3',m['hashes']['server/oci-pair.sh'])
collect=collect.replace("inspect(p,0,sources=reviewed,sql_version='0.1.18')", "inspect(p,0,sources=reviewed,sql_version='0.1.18',wal_sync_method='open_datasync')")
needle=" return dict(scope='Instrumented broker-only diagnosis; no matched comparison or acceptance'"
start=collect.index(needle);end=collect.index('\n\nroot=',start)
collect=collect[:start]+''' from compare_wal_sync import compare as compare_sync
 return compare_sync(Path('benchmarks/omb/results/2026-11-11/startup85k-1'),p,
                     Path('benchmarks/omb/results/2026-11-11/startup-diagnostic-deployment/manifest.json'), expected/'manifest.json')
'''+collect[end:]
ast.parse(collect);(new/'collect-cloud-walsync85k1.py').write_text(collect)
shutil.copyfile(root/'.dev/wal-sync-harness-tests.log',new/'harness-tests.log')
print('Frozen',len(m['hashes']),'sources; candidate runner',m['hashes']['server/oci-pair.sh'])
