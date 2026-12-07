from pathlib import Path
import ast,json,hashlib
p=Path(__file__).resolve().parent
for variant,predecessor in [('cached','cached85k1'),('default','cached85k2')]:
 ident='spiplan-'+variant+'85k-2';short='spiplan-'+variant+'85k2'
 s=(p/'deploy-spiplan-cached85k1.py').read_text()
 s=s.replace('spiplan-cached85k-1',ident).replace('spiplan-cached85k1',short)
 s=s.replace('spi-plan-deploy-cached-1','spi-plan-deploy-'+variant+'-2').replace('incoming-spiplan-cached1','incoming-spiplan-'+variant+'2')
 s=s.replace("'--append-plan-variant','cached'","'--append-plan-variant','"+variant+"'")
 a=s.index("previous=json.loads");b=s.index('for name,invocation in checks:',a)
 prior_label='018-spiplan-'+predecessor[:-1]+'-'+predecessor[-1]
 s=s[:a]+f"""previous=json.loads((root/'.dev/omb-cloud-spiplan-{predecessor}.json').read_text());assert previous['pair_phase']=='complete'
checks.extend([(previous['unit'],previous['controller_invocation']),('{ 'omb-cloud-pair-'+prior_label+'.service' }',previous['pair_invocation'])])
"""+s[b:]
 ast.parse(s);(p/('deploy-'+short+'.py')).write_text(s)
 s=(p/'collect-spiplan-default85k1.py').read_text().replace('spiplan-default85k-1',ident).replace('spiplan-default85k1',short)
 s=s.replace("=='default'","=="+repr(variant)).replace("LIBRARIES['default']","LIBRARIES["+repr(variant)+"]")
 if variant=='default':
  a=s.index(" return dict(scope='Instrumented broker-only");b=s.index('\n\nroot=',a)
  s=s[:a]+" from compare_append_plan import compare as compare_plans\n return compare_plans(p,Path('benchmarks/omb/results/2026-11-11/spiplan-cached85k-2'),expected/'manifest.json')\n"+s[b:]
 ast.parse(s);(p/('collect-'+short+'.py')).write_text(s)
names=[prefix+'spiplan-'+variant+'85k2.py' for variant in ('cached','default') for prefix in ('deploy-','collect-')]
(p/'reverse-source-hashes.json').write_text(json.dumps({n:hashlib.sha256((p/n).read_bytes()).hexdigest() for n in names},indent=2)+'\n')
