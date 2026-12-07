from pathlib import Path
import ast
root=Path.cwd();src=(root/'.dev/deploy-capacity90k1.py').read_text()
def replace(old,new):
 global src
 assert old in src,old
 src=src.replace(old,new)
replace('Deploy the frozen 90k candidate only after three verified 85k pairs and idle-host gates.','Deploy the frozen 85k diagnostic only after the verified 90k pair and idle-host gates.')
replace("label='018-capacity90k-1';unit='omb-cloud-controller-capacity90k-1.service'","label='018-startup85k-1';unit='omb-cloud-controller-startup85k-1.service'")
replace("marker=root/'.dev/omb-cloud-capacity90k1.json'","marker=root/'.dev/omb-cloud-startup85k1.json'")
replace("root/'.dev/omb-cloud-jdk21-85k3.json'","root/'.dev/omb-cloud-capacity90k1.json'")
replace("[base/f'jdk21-85k-{n}' for n in (1,2,3)]","[base/'capacity90k-1']")
replace("report['trial_count']==3","report['trial_count']==1")
replace("trial['offered_messages_per_second']==85000","trial['offered_messages_per_second']==90000")
replace("omb-cloud-pair-018-jdk21-85k-3.service","omb-cloud-pair-018-capacity90k-1.service")
replace("evidence=base/'capacity-next-deployment'","evidence=root/'benchmarks/omb/results/2026-11-11/startup-diagnostic-deployment'")
replace(".dev/capacity-next-deployment.tar.gz",".dev/startup-diagnostic-deployment.tar.gz")
replace('capacity90k-1-installation.json','startup85k-1-installation.json')
replace('capacity90k-1-launch.json','startup85k-1-launch.json')
replace("'--rate','90k'","'--rate','85k'")
replace("'--candidate-pair','--partition-guard-candidate'","'--diagnostic-broker-only','--diagnostic-timing','--partition-guard-candidate'")
# Modify and re-encode the bounded remote installer string without changing its structure.
tree=ast.parse(src);node=next(n for n in tree.body if isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='program' for t in n.targets))
program=ast.literal_eval(node.value)
program=program.replace('/home/ubuntu/capacity-next-deploy-1','/home/ubuntu/startup-diagnostic-deploy-1').replace('.incoming-capacity-next1','.incoming-startupdiag1')
needle="  profile=json.loads(pathlib.Path('/home/ubuntu/omb-volume-profile.json').read_text())"
assert needle in program
program=program.replace(needle,"  subprocess.run(['pidstat','-V'],check=True,capture_output=True)\n"+needle)
lines=src.splitlines(keepends=True);lines[node.lineno-1:node.end_lineno]=['program='+repr(program)+'\n'];src=''.join(lines)
compile(src,'deploy-startup85k1.py','exec');compile(program,'remote-installer','exec')
out=root/'benchmarks/omb/results/2026-11-11/startup85k-launch-preparation';out.mkdir(exist_ok=False)
(root/'.dev/deploy-startup85k1.py').write_text(src);(out/'deploy-startup85k1.py').write_text(src)
t=(root/'benchmarks/omb/results/2026-11-10/capacity90k-launch-preparation/test_launch_gates.py').read_text()
t=t.replace('2026-11-10','2026-11-11').replace('capacity-next-deployment','startup-diagnostic-deployment').replace('omb-cloud-jdk21-85k3.json','omb-cloud-capacity90k1.json').replace('omb-cloud-controller-jdk21-85k-3.service','omb-cloud-controller-capacity90k-1.service').replace('omb-cloud-capacity90k1.json\'\n        self.calls','omb-cloud-startup85k1.json\'\n        self.calls')
t=t.replace('trial_count=3','trial_count=1').replace('offered_messages_per_second=85000','offered_messages_per_second=90000').replace('deploy-capacity90k1.py','deploy-startup85k1.py').replace('frozen_90k_contract','frozen_85k_diagnostic_contract').replace("], '90k')","], '85k')")
needle="        self.assertEqual(command[command.index('--order')+1], 'broker-first')"
assert needle in t
t=t.replace(needle,needle+"\n        self.assertIn('--diagnostic-broker-only',command)\n        self.assertIn('--diagnostic-timing',command)\n        self.assertNotIn('--candidate-pair',command)")
(out/'test_launch_gates.py').write_text(t)
print(out)
