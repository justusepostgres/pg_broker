import ast,json,shutil,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
import sys
sys.path.insert(0,str(Path('benchmarks/omb').resolve()))
import compare_append_plan
BASE=Path('benchmarks/omb/results/2026-11-11')
PREP=BASE/'spi-plan-benchmark-preparation'
def verifier(variant,trial=1):
 tree=ast.parse((PREP/f'collect-spiplan-{variant}85k{trial}.py').read_text());ns={}
 exec(compile(ast.Module(body=[n for n in tree.body if isinstance(n,(ast.Import,ast.ImportFrom,ast.FunctionDef))],type_ignores=[]),'<collector>','exec'),ns)
 return ns['compare']
class PreparationTests(unittest.TestCase):
 def test_full_collectors_and_wrong_library_rejection(self):
  with tempfile.TemporaryDirectory() as temp:
   paths={}
   for variant in ('default','cached'):
    p=Path(temp)/variant;paths[variant]=p;shutil.copytree(BASE/'startup85k-1',p)
    (p/'runner.sh').write_bytes((BASE/'spi-plan-deployment/server/oci-pair.sh').read_bytes())
    (p/'append-plan-variant.txt').write_text(variant)
    for name in ('extension-binary.txt','extension-after-restart.txt'):
     (p/name).write_text(compare_append_plan.LIBRARIES[variant]+'  /opt/pgsql/lib/pg_broker.so\n')
    (p/'wal-settings-after-restart.txt').write_bytes((p/'wal-settings.txt').read_bytes())
    target=p/'broker-limits.txt';target.write_text(target.read_text().replace('018-startup85k-1','018-synthetic-'+variant))
   verifier('default')([paths['default']])
   verifier('cached',2)([paths['cached']])
   verifier('default',3)([paths['default']])
   original=compare_append_plan.compare
   def compare(reference,candidate,manifest):
    return original(paths['default'],paths['cached'],manifest)
   with patch.object(compare_append_plan,'compare',side_effect=compare):
    report=verifier('cached')([paths['cached']])
    self.assertEqual(report['candidate_end_to_end_p99_ratio'],1)
    reverse=verifier('default',2)([paths['default']])
    self.assertEqual(reverse['candidate_end_to_end_p99_ratio'],1)
    third=verifier('cached',3)([paths['cached']])
    self.assertEqual(third['candidate_end_to_end_p99_ratio'],1)
    (paths['cached']/'extension-after-restart.txt').write_text(compare_append_plan.LIBRARIES['default'])
    with self.assertRaises(AssertionError):verifier('cached')([paths['cached']])
 def assert_gate(self,variant,trial,blocked_name,blocked_json,message):
  import runpy,remote_client,read_only_collection
  original_read=Path.read_text;original_exists=Path.exists;original_open=Path.open
  marker=Path(f'.dev/omb-cloud-spiplan-{variant}85k{trial}.json').resolve()
  before=marker.read_bytes() if marker.exists() else None
  def read(path,*args,**kwargs):
   if path.name==blocked_name:return json.dumps(blocked_json)
   return original_read(path,*args,**kwargs)
  def exists(path):
   # Existing real launch evidence must neither bypass this gate test nor change.
   if path.resolve()==marker:return False
   return original_exists(path)
  def open_read_only(path,mode='r',*args,**kwargs):
   if any(flag in mode for flag in ('w','a','x','+')):raise AssertionError('unexpected file mutation')
   return original_open(path,mode,*args,**kwargs)
  with patch.object(Path,'read_text',read),patch.object(Path,'exists',exists),patch.object(remote_client,'ssh') as ssh,patch.object(read_only_collection,'service') as service,patch.object(Path,'open',open_read_only):
   with self.assertRaisesRegex(AssertionError,message):runpy.run_path(str(PREP/f'deploy-spiplan-{variant}85k{trial}.py'))
   ssh.assert_not_called();service.assert_not_called()
  self.assertEqual(marker.read_bytes() if marker.exists() else None,before)
 def test_launch_requires_completed_archive_before_network_or_intent(self):
  for trial in (1,2,3):
   for variant in ('default','cached'):
    with self.subTest(trial=trial,variant=variant):
     self.assert_gate(variant,trial,'omb-archive-jdk21-85k3.json',{'phase':'observing'},'^$')
 def test_reverse_launch_requires_collected_predecessor(self):
  for variant,previous in [('cached','cached85k1'),('default','cached85k2')]:
   with self.subTest(variant=variant):
    self.assert_gate(variant,2,'omb-cloud-spiplan-'+previous+'.json',{'pair_phase':'observing'},'^$')
 def test_reverse_sequence_stops_before_network_or_launch(self):
  import runpy,remote_client,read_only_collection,subprocess
  original=Path.read_text
  def read(path,*args,**kwargs):
   if path.name=='omb-cloud-spiplan-cached85k1.json':return '{"pair_phase":"observing"}'
   return original(path,*args,**kwargs)
  with patch.object(Path,'read_text',read),patch.object(remote_client,'ssh') as ssh,patch.object(read_only_collection,'service') as service,patch.object(subprocess,'run') as run:
   with self.assertRaisesRegex(AssertionError,'first pair must pass full collection'):
    runpy.run_path(str(PREP/'run-reverse-sequence.py'))
   ssh.assert_not_called();service.assert_not_called();run.assert_not_called()
 def test_third_launch_requires_predecessor_and_expanded_runtime_checks(self):
  for variant,previous in [('default','default85k2'),('cached','default85k3')]:
   self.assert_gate(variant,3,'omb-cloud-spiplan-'+previous+'.json',{'pair_phase':'observing'},'^$')
   for runtime in ('cached','default'):
    self.assert_gate(variant,3,'omb-spiplan018-runtime-errors-'+runtime+'.json',{'phase':'observing'},'^$')
 def test_all_sequence_sources_are_pinned(self):
  import hashlib
  for trial,filename in [(1,'sequence-source-hashes.json'),(2,'reverse-source-hashes.json'),(3,'third-source-hashes.json')]:
   expected={prefix+'spiplan-'+variant+'85k'+str(trial)+'.py' for prefix in ('deploy-','collect-') for variant in ('default','cached')}
   hashes=json.loads((PREP/filename).read_text());self.assertEqual(set(hashes),expected)
   for name,digest in hashes.items():self.assertEqual(hashlib.sha256((PREP/name).read_bytes()).hexdigest(),digest)
if __name__=='__main__':unittest.main()
