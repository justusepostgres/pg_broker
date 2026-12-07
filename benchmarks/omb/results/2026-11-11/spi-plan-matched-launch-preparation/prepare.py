"""Prepare one fresh cached/Kafka pair; never deploy from this generator."""
import ast
import hashlib
import json
from pathlib import Path
import textwrap

base=Path('benchmarks/omb/results/2026-11-11')
out=Path(__file__).resolve().parent
diagnostic=base/'spi-plan-benchmark-preparation'
s=(diagnostic/'deploy-spiplan-cached85k3.py').read_text()
s=s.replace('spiplan-cached85k-3','spiplan-kafka85k-1').replace('spiplan-cached85k3','spiplan-kafka85k1')
s=s.replace('spi-plan-deployment','spi-plan-matched-deployment')
s=s.replace('spi-plan-deploy-cached-3','spi-plan-matched-deploy-1').replace('incoming-spiplan-cached3','incoming-spiplan-kafka1')
s=s.replace("order='broker-first'","order='kafka-first'").replace("'--order','broker-first'","'--order','kafka-first'")
s=s.replace("'--diagnostic-broker-only','--diagnostic-timing',","'--candidate-pair',")
s=s.replace('omb-cloud-spiplan-default85k3.json','omb-cloud-spiplan-cached85k3.json')
s=s.replace('omb-cloud-pair-018-spiplan-default85k-3.service','omb-cloud-pair-018-spiplan-cached85k-3.service')
at=s.index('for name,invocation in checks:')
digest=hashlib.sha256((diagnostic/'compare-series.py').read_bytes()).hexdigest()
gate=f"""import importlib.util
series_path=root/'benchmarks/omb/results/2026-11-11/spi-plan-benchmark-preparation/compare-series.py'
assert hashlib.sha256(series_path.read_bytes()).hexdigest()=={digest!r}
spec=importlib.util.spec_from_file_location('diagnostic_series',series_path)
series_module=importlib.util.module_from_spec(spec);spec.loader.exec_module(series_module)
series_report=series_module.series(root/'benchmarks/omb/results/2026-11-11',3)
for trial in series_report['pairs']:
 for side in ('reference','candidate'):
  assert trial['comparison'][side]['publish_error_msg_s_max']==0, 'diagnostic publish errors require investigation'
"""
s=s[:at]+gate+s[at:]
ast.parse(s);(out/'deploy.py').write_text(s)
s=Path('benchmarks/omb/results/2026-11-10/jdk21-85k-repeat3-preparation/collect-cloud-jdk21-85k3.py').read_text()
s=s.replace('2026-11-10/jdk21-85k-deployment','2026-11-11/spi-plan-matched-deployment')
s=s.replace('jdk21-85k-3','spiplan-kafka85k-1').replace('jdk21-85k3','spiplan-kafka85k1').replace('2026-11-10','2026-11-11')
at=s.index(' return compare_pair(')
validation=""" assert (p/'append-plan-variant.txt').read_text().strip()=='cached'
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
"""
s=s[:at]+validation+s[at:]
s=s.replace("expected_gateway_sha256='9130352c6bdd0a78321ce4bbea5ea4badb9714f23222f2abfab86b433c6bf43e')",
            "expected_gateway_sha256='9130352c6bdd0a78321ce4bbea5ea4badb9714f23222f2abfab86b433c6bf43e',\n                     expected_extension_sha256='54980f7a3ceab591e9bfd3eda0c040b6fc26bb6e20096237d341192c8272fa3f')")
ast.parse(s);(out/'collect.py').write_text(s)
(out/'source-hashes.json').write_text(json.dumps({name:hashlib.sha256((out/name).read_bytes()).hexdigest() for name in ('deploy.py','collect.py')},indent=2)+'\n')
sequence=(diagnostic/'run-third-sequence.py').read_text()
head=sequence[:sequence.index('predecessor=')]
head=head.replace('third-source-hashes.json','source-hashes.json')
head=head.replace('Run the third fresh uncached/cached pair after the second pair is fully collected.',
                  'Launch one gated matched pair and collect its original invocation; never replay launch.')
body=textwrap.dedent(sequence[sequence.index(" short='spiplan-'"):])
body=body.replace("short='spiplan-'+variant+'85k3'", "short='spiplan-kafka85k1'")
body=body.replace("reviewed('deploy-'+short+'.py')", "reviewed('deploy.py')")
body=body.replace("reviewed('collect-'+short+'.py')", "reviewed('collect.py')")
body=body.replace("print('Collected',variant,", "print('Collected matched pair',")
ast.parse(head+body);(out/'run.py').write_text(head+body)
