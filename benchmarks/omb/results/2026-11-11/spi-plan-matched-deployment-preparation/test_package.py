import ast
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import tarfile
import unittest
from unittest.mock import patch

spec=importlib.util.spec_from_file_location('package',Path(__file__).with_name('prepare.py'))
module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)


class PackageTests(unittest.TestCase):
    def test_reproducible_bundle_contains_reviewed_files_only(self):
        files,bundle=module.package()
        self.assertEqual(bundle,module.archive(dict(reversed(list(files.items())))))
        self.assertEqual(bundle,Path('.dev/spi-plan-matched-deployment.tar.gz').read_bytes())
        self.assertEqual(len(files),52)
        with tarfile.open(fileobj=io.BytesIO(bundle),mode='r:gz') as archive:
            self.assertEqual(set(archive.getnames()),set(files))
            for item in archive.getmembers():
                self.assertTrue(item.isfile())
                self.assertEqual(archive.extractfile(item).read(),files[item.name])
        manifest=json.loads(files['manifest.json'])
        for name,digest in manifest['hashes'].items():
            self.assertEqual(hashlib.sha256(files[name]).hexdigest(),digest)
            if name.endswith('.py'):ast.parse(files[name])
            if name.endswith('.sh'):
                subprocess.run(['bash','-n'],input=files[name],capture_output=True,check=True)

    def test_unreviewed_harness_edit_cannot_enter_package(self):
        original=Path.read_bytes
        def changed(path):
            data=original(path)
            if path==Path('benchmarks/omb/environment.py'):return data+b'\n# unreviewed\n'
            return data
        with patch.object(Path,'read_bytes',changed):
            with self.assertRaisesRegex(AssertionError,'harness changed after review'):
                module.package()


if __name__=='__main__':unittest.main()
