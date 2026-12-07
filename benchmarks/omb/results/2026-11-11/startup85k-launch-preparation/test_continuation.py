"""Observer gating only; all service queries and child launches are simulated."""
import contextlib
import io
import json
from pathlib import Path
import runpy
import sys
import tempfile
import types
import unittest
from unittest.mock import patch
HERE=Path(__file__).resolve().parent
class Continuation(unittest.TestCase):
 def run_case(self,live=False,collected=True,failed=False):
  with tempfile.TemporaryDirectory() as temp:
   root=Path(temp);(root/'.dev').mkdir()
   (root/'.dev/omb-cloud-capacity90k1.json').write_text(json.dumps(dict(pair_phase='complete' if collected else 'running',pair_invocation='372e1de46efd4311a4af0405112a2615',controller_invocation='9d13368daefd4043870fcca5346b8fec',unit='omb-cloud-controller-capacity90k-1.service')))
   def service(state,unit,invocation):
    return dict(MainPID='1' if live else '0',SubState='running' if live else 'failed' if failed else 'exited',Result='exit-code' if failed else 'success',ExecMainStatus='1' if failed else '0',InvocationID=invocation)
   with patch.dict(sys.modules,{'read_only_collection':types.SimpleNamespace(service=service)}),contextlib.chdir(root),contextlib.redirect_stdout(io.StringIO()),patch('subprocess.run') as run,patch('time.monotonic',side_effect=[0,6000]):
    if live or not collected:
     with self.assertRaises(TimeoutError):runpy.run_path(str(HERE/'after-capacity90k-startup85k.py'))
     run.assert_not_called()
    elif failed:
     with self.assertRaises(AssertionError):runpy.run_path(str(HERE/'after-capacity90k-startup85k.py'))
     run.assert_not_called()
    else:
     runpy.run_path(str(HERE/'after-capacity90k-startup85k.py'))
     self.assertEqual([c.args[0][1] for c in run.call_args_list],['.dev/start-omb-archive-jdk21-85k2.py','.dev/after-archive-startup85k1.py'])
 def test_live_pair_never_launches(self):self.run_case(live=True)
 def test_uncollected_pair_never_launches(self):self.run_case(collected=False)
 def test_failed_pair_never_launches(self):self.run_case(failed=True)
 def test_completed_collected_pair_chains_once(self):self.run_case()
if __name__=='__main__':unittest.main()
