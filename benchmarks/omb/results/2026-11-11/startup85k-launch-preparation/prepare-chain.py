from pathlib import Path
root=Path.cwd();out=root/'benchmarks/omb/results/2026-11-11/startup85k-launch-preparation'
s=(root/'.dev/start-omb-archive-jdk21-85k1.py').read_text()
s=s.replace('omb-archive-jdk21-85k1.json','omb-archive-jdk21-85k2.json').replace('omb-cloud-jdk21-85k3.json','omb-cloud-capacity90k1.json').replace('third repeat must be collected','90k pair must be collected').replace('omb-cloud-pair-018-jdk21-85k-3.service','omb-cloud-pair-018-capacity90k-1.service')
s=s.replace("[base/f'jdk21-85k-{n}' for n in (1,2,3)]","[base/'capacity90k-1',base/'jdk21-85k-2']").replace("report['trial_count']==3","report['trial_count']==2")
# Different rates are intentionally not compared; validate each completed pair separately.
s=s.replace("report=compare([base/'capacity90k-1',base/'jdk21-85k-2'],verify_environment=True,expected_sql_version='0.1.18',expected_gateway_sha256='9130352c6bdd0a78321ce4bbea5ea4badb9714f23222f2abfab86b433c6bf43e')\nassert report['trial_count']==2\nfor trial in report['trials']:","trials=[]\nfor directory in (base/'capacity90k-1',base/'jdk21-85k-2'):\n report=compare([directory],verify_environment=True,expected_sql_version='0.1.18',expected_gateway_sha256='9130352c6bdd0a78321ce4bbea5ea4badb9714f23222f2abfab86b433c6bf43e')\n assert report['trial_count']==1\n trials.extend(report['trials'])\nfor trial in trials:")
s=s.replace('omb-archive-jdk21-85k-1.service','omb-archive-jdk21-85k-2.service').replace("label='018-jdk21-85k-1'","label='018-jdk21-85k-2'").replace('a08fd45b97b441af8b872bb6175a3967','891c63d514904ec0a24bd5c99fee5154')
# Record intent exclusively, just as the other launchers do.
s=s.replace("marker.write_text(json.dumps(state,indent=2)+'\\n')\n# Reuse", "with marker.open('x') as file:json.dump(state,file,indent=2)\n# Reuse")
files={'start-omb-archive-jdk21-85k2.py':s}
s=(root/'.dev/after-archive-capacity90k1.py').read_text().replace('omb-archive-jdk21-85k1.json','omb-archive-jdk21-85k2.json').replace('omb-cloud-capacity90k1.json','omb-cloud-startup85k1.json').replace('omb-pair-018-jdk21-85k-1','omb-pair-018-jdk21-85k-2').replace('jdk21-85k-1-completed-journal','jdk21-85k-2-completed-journal').replace('jdk21-85k-1-service','jdk21-85k-2-service').replace('deploy-capacity90k1.py','deploy-startup85k1.py').replace('omb-cloud-pair-018-capacity90k-1.service','omb-cloud-pair-018-startup85k-1.service').replace('collect-cloud-capacity90k1.py','collect-cloud-startup85k1.py')
s=s.replace('This launcher checks exact predecessors, archive UUID/space, frozen hashes and Java.','This launcher checks exact predecessors, free space, frozen hashes and Java.')
files['after-archive-startup85k1.py']=s
s=(root/'.dev/after-repeat3-capacity90k.py').read_text()
s=s.replace('Observe exact trial 3, require verified collection, then archive and run 90k once.','Observe exact 90k pair, require verified collection, then archive and diagnose 85k once.').replace('omb-cloud-jdk21-85k3.json','omb-cloud-capacity90k1.json').replace('b765fa4355294a9dac37c77e34143578','372e1de46efd4311a4af0405112a2615').replace('16d7700c134842019ddf73e233ecdeb0','9d13368daefd4043870fcca5346b8fec').replace('omb-archive-jdk21-85k1.json','omb-archive-jdk21-85k2.json')
s=s.replace("assert not (root/'.dev/omb-cloud-capacity90k1.json').exists()","assert not (root/'.dev/omb-cloud-startup85k1.json').exists()")
s=s.replace('omb-cloud-pair-018-jdk21-85k-3.service','omb-cloud-pair-018-capacity90k-1.service').replace('start-omb-archive-jdk21-85k1.py','start-omb-archive-jdk21-85k2.py').replace('after-archive-capacity90k1.py','after-archive-startup85k1.py')
files['after-capacity90k-startup85k.py']=s
for name,s in files.items():
 compile(s,name,'exec');(root/'.dev'/name).write_text(s);(out/name).write_text(s)
(out/'prepare-chain.py').write_bytes(Path('/tmp/prepare-startup-chain.py').read_bytes())
print('Three follow-up scripts prepared; not started.')
