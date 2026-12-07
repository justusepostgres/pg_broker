import hashlib
import io
import json
from pathlib import Path
import runpy
import sys
import tarfile
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path('benchmarks/omb').resolve()))
import remote_client
import read_only_collection
BASE=Path('benchmarks/omb/results/2026-11-11')


class RuntimePreparationTests(unittest.TestCase):
    def test_only_error_test_changes_and_bundle_is_pinned(self):
        def contents(path):
            with tarfile.open(fileobj=io.BytesIO(path.read_bytes()),mode='r:gz') as archive:
                return {m.name:archive.extractfile(m).read() for m in archive.getmembers()}
        old=contents(Path('.dev/spiplan018-runtime-7-tests.tar.gz'))
        for variant in ('cached','default'):
            out=BASE/('spi-plan-runtime-errors-'+variant)
            bundle=Path('.dev/spiplan018-runtime-errors-'+variant+'-tests.tar.gz')
            manifest=json.loads((out/'bundle.json').read_text())
            self.assertEqual(hashlib.sha256(bundle.read_bytes()).hexdigest(),manifest['sha256'])
            self.assertIn(manifest['sha256'],(out/'run.sh').read_text())
            new=contents(bundle)
            self.assertEqual(old.keys(),new.keys())
            self.assertEqual([name for name in new if new[name]!=old[name]],['tests/test_spi_plan_cache.py'])
            for name,data in new.items():self.assertEqual(hashlib.sha256(data).hexdigest(),manifest['files'][name])
            self.assertIn('tests=9,repeated_after_restart=6',(out/'collect.py').read_text())

    def test_unfinished_benchmark_prevents_network_and_launch_intent(self):
        read=Path.read_text; original_open=Path.open
        def pending(path,*args,**kwargs):
            if path.name=='omb-cloud-spiplan-default85k2.json':return '{"pair_phase":"observing"}'
            return read(path,*args,**kwargs)
        def read_only(path,mode='r',*args,**kwargs):
            if any(flag in mode for flag in ('w','a','x','+')):raise AssertionError('unexpected mutation')
            return original_open(path,mode,*args,**kwargs)
        for variant in ('cached','default'):
            with patch.object(Path,'read_text',pending),patch.object(Path,'open',read_only),patch.object(remote_client,'ssh') as ssh,patch.object(read_only_collection,'service') as service:
                with self.assertRaisesRegex(AssertionError,'reverse performance pair must be collected first'):
                    runpy.run_path(str(BASE/('spi-plan-runtime-errors-'+variant)/'launch.py'))
                ssh.assert_not_called();service.assert_not_called()


if __name__=='__main__':unittest.main()
