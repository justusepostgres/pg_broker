from pathlib import Path
import ast,json
base=Path('benchmarks/omb/results/2026-11-11');out=base/'spi-plan-benchmark-preparation'
manifest=json.loads((base/'spi-plan-deployment/manifest.json').read_text())
for variant in ('default','cached'):
 ident='spiplan-'+variant+'85k-1';short='spiplan-'+variant+'85k1'
 s=(base/'wal-sync-deployment/deploy-walsync85k1.py').read_text()
 a=s.index('previous=json.loads');b=s.index("evidence=root/",a)
 pre="""binary='9130352c6bdd0a78321ce4bbea5ea4badb9714f23222f2abfab86b433c6bf43e'
server=dict(host='170.9.24.220',key=str(root/'.dev/oci-cnpg-key'),known_hosts=str(root/'.dev/oci-omb-known-hosts'))
archive=json.loads((root/'.dev/omb-archive-jdk21-85k3.json').read_text());assert archive['phase']=='complete'
checks=[(archive['unit'],archive['invocation'])]
for filename in ('omb-spiplan018-runtime-7.json','omb-spiplan018-runtime-default.json'):
 runtime=json.loads((root/'.dev'/filename).read_text());assert runtime['phase']=='verified'
 checks.append((runtime['unit'],runtime['invocation']))
previous={'pair_invocation':archive['invocation']}
"""
 if variant=='cached':
  pre+="""previous=json.loads((root/'.dev/omb-cloud-spiplan-default85k1.json').read_text());assert previous['pair_phase']=='complete'
checks.extend([(previous['unit'],previous['controller_invocation']),('omb-cloud-pair-018-spiplan-default85k-1.service',previous['pair_invocation'])])
"""
 pre+="""for name,invocation in checks:
 status=service(server,name,invocation)
 assert status['MainPID']=='0' and status['SubState']=='exited' and status['Result']=='success' and status['ExecMainStatus']=='0'
"""
 s=s[:a]+pre+s[b:]
 s=s.replace('walsync85k-1',ident).replace('walsync85k1',short).replace('wal-sync-deployment','spi-plan-deployment').replace('wal-sync-deploy-1','spi-plan-deploy-'+variant+'-1').replace('incoming-walsync1','incoming-spiplan-'+variant+'1')
 s=s.replace("'--wal-sync-method','open_datasync'","'--append-plan-variant','"+variant+"'")
 s=s.replace('Deploy the WAL sync variant after verified baseline, filesystem probe and idle-host gates.', 'Deploy one validated append-plan variant after archive and runtime gates.')
 ast.parse(s);(out/('deploy-'+short+'.py')).write_text(s)
 s=(base/'startup85k-launch-preparation/collect-cloud-startup85k1.py').read_text().replace('startup-diagnostic-deployment','spi-plan-deployment').replace('startup85k-1',ident).replace('startup85k1',short).replace('startup85k018-1',ident)
 s=s.replace('9111fc989cb6513e81b59dfe8cc45f25d8fb45dbda11da3d0f38731163f3ccd3',manifest['hashes']['server/oci-pair.sh'])
 needle=" analysis,_,_=inspect(p,0,sources=reviewed,sql_version='0.1.18')"
 check="""
 from compare_append_plan import LIBRARIES
 assert (p/'append-plan-variant.txt').read_text().strip()==VARIANT
 for name in ('extension-binary.txt','extension-after-restart.txt'):
  assert (p/name).read_text().split()[0]==LIBRARIES[VARIANT]
 assert (p/'wal-settings-after-restart.txt').read_text().strip()=='off|on|16MB|fdatasync|on|on|on'
""".replace('VARIANT',repr(variant))
 s=s.replace(needle,needle+check)
 if variant=='cached':
  a=s.index(" return dict(scope='Instrumented broker-only");b=s.index('\n\nroot=',a)
  s=s[:a]+" from compare_append_plan import compare as compare_plans\n return compare_plans(Path('benchmarks/omb/results/2026-11-11/spiplan-default85k-1'),p,expected/'manifest.json')\n"+s[b:]
 ast.parse(s);(out/('collect-'+short+'.py')).write_text(s)
