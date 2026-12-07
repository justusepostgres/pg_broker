import ast,json,runpy,sys,unittest,tempfile,shutil
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0,str(Path('benchmarks/omb').resolve()))
import remote_client,read_only_collection
BASE=Path('benchmarks/omb/results/2026-11-11')
PREP=BASE/'wal-sync-deployment'
class Preparation(unittest.TestCase):
 def test_launcher_validates_baseline_before_network(self):
  class ReachedPreflight(Exception):pass
  calls=[]
  def terminal(state,unit,invocation):
   calls.append((unit,invocation));return dict(MainPID='0',SubState='exited',Result='success',ExecMainStatus='0')
  with patch.object(read_only_collection,'service',side_effect=terminal),patch.object(remote_client,'ssh',side_effect=ReachedPreflight):
   with self.assertRaises(ReachedPreflight):runpy.run_path(str(PREP/'deploy-walsync85k1.py'))
  self.assertEqual(len(calls),3)
  self.assertFalse(Path('.dev/omb-cloud-walsync85k1.json').exists())
 def test_collector_accepts_only_candidate_contract(self):
  tree=ast.parse((PREP/'collect-cloud-walsync85k1.py').read_text());ns={}
  exec(compile(ast.Module(body=[n for n in tree.body if isinstance(n,(ast.Import,ast.ImportFrom,ast.FunctionDef))],type_ignores=[]),'<collector>','exec'),ns)
  with tempfile.TemporaryDirectory() as temp:
   p=Path(temp)/'synthetic';shutil.copytree(BASE/'startup85k-1',p)
   with self.assertRaises(AssertionError):ns['compare']([p])
   (p/'runner.sh').write_bytes((PREP/'server/oci-pair.sh').read_bytes())
   for name in ('wal-settings.txt','wal-settings-after-restart.txt'):(p/name).write_text('off|on|16MB|open_datasync|on|on|on\n')
   target=p/'instrumentation.json';m=json.loads(target.read_text());m['wal_sync_method']='open_datasync';target.write_text(json.dumps(m))
   target=p/'broker-limits.txt';target.write_text(target.read_text().replace('018-startup85k-1','018-synthetic-candidate'))
   result=ns['compare']([p]);self.assertEqual(result['candidate_end_to_end_p99_ratio'],1)
   (p/'wal-settings-after-restart.txt').write_text('off|on|16MB|fdatasync|on|on|on')
   with self.assertRaisesRegex(ValueError,'across restart'):ns['compare']([p])
if __name__=='__main__':unittest.main()
