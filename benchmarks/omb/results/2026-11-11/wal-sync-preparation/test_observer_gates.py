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
sys.path.insert(0,str(Path(__file__).resolve().parents[5]/'benchmarks/omb'))
from unittest.mock import patch
HERE=Path(__file__).resolve().parent
class Continuation(unittest.TestCase):
 def run_case(self,live=False,collected=True,failed=False):
  with tempfile.TemporaryDirectory() as temp:
   root=Path(temp);(root/'.dev').mkdir()
   (root/'.dev/omb-cloud-startup85k1.json').write_text(json.dumps(dict(pair_phase='complete' if collected else 'running',pair_invocation='5e6813af151f42828ee97caae38200b5',controller_invocation='a9a34a6e9b144a2aaaa7ac50f0d3307c',unit='omb-cloud-controller-startup85k-1.service')))
   def service(state,unit,invocation):
    return dict(MainPID='1' if live else '0',SubState='running' if live else 'failed' if failed else 'exited',Result='exit-code' if failed else 'success',ExecMainStatus='1' if failed else '0',InvocationID=invocation)
   with patch.dict(sys.modules,{'read_only_collection':types.SimpleNamespace(service=service),'remote_client':types.SimpleNamespace(ssh=lambda *a,**k: (_ for _ in ()).throw(AssertionError('unexpected SSH')))}),contextlib.chdir(root),contextlib.redirect_stdout(io.StringIO()),patch('subprocess.run') as run,patch('time.monotonic',side_effect=[0,6000]):
    if live or not collected:
     with self.assertRaises(TimeoutError):runpy.run_path(str(HERE/'after-startup85k.py'))
     run.assert_not_called()
    elif failed:
     with self.assertRaises(AssertionError):runpy.run_path(str(HERE/'after-startup85k.py'))
     run.assert_not_called()
 def test_live_pair_never_launches(self):self.run_case(live=True)
 def test_uncollected_pair_never_launches(self):self.run_case(collected=False)
 def test_failed_pair_never_launches(self):self.run_case(failed=True)
if __name__=='__main__':unittest.main()
