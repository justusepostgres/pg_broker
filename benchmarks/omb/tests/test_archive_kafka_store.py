import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import test_compare  # Establishes the harness module path.
import archive_kafka_store as archive


class ArchiveTests(unittest.TestCase):
    def test_inventory_rejects_symlinks_and_detects_changed_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'record').write_bytes(b'one')
            before = archive.inventory(root)
            (root / 'record').write_bytes(b'two')
            self.assertNotEqual(before, archive.inventory(root))
            (root / 'link').symlink_to(root / 'record')
            with self.assertRaisesRegex(ValueError, 'link or special'):
                archive.inventory(root)

    def fixture(self, root):
        source = root / 'source'
        source.mkdir()
        (source / 'partition').mkdir()
        (source / 'partition' / 'log').write_bytes(b'records\x00\xff')
        return source, root / 'archive'

    def copy(self, *args):
        shutil.copytree(args[-2], args[-1], dirs_exist_ok=True)
        return ''

    def test_verified_reclaim_preserves_bytes_and_original_path(self):
        with tempfile.TemporaryDirectory() as directory:
            source, target = self.fixture(Path(directory))
            expected = archive.inventory(source)
            phases = []
            with patch.object(archive, 'run', side_effect=self.copy):
                archive.relocate(source, target, expected, lambda p, **k: phases.append(p), True)
            self.assertEqual(phases, ['copying', 'verified', 'reclaiming', 'complete'])
            self.assertTrue(source.is_symlink())
            self.assertEqual(archive.inventory(target), expected)
            self.assertEqual((source / 'partition/log').read_bytes(), b'records\x00\xff')
            self.assertFalse(source.with_name('source.archive-verified').exists())

    def test_copy_only_retains_original(self):
        with tempfile.TemporaryDirectory() as directory:
            source, target = self.fixture(Path(directory))
            expected = archive.inventory(source)
            with patch.object(archive, 'run', side_effect=self.copy):
                archive.relocate(source, target, expected, lambda *a, **k: None, False)
            self.assertFalse(source.is_symlink())
            self.assertEqual(archive.inventory(source), expected)
            self.assertEqual(archive.inventory(target), expected)

    def test_corrupted_copy_never_reclaims_original(self):
        with tempfile.TemporaryDirectory() as directory:
            source, target = self.fixture(Path(directory))
            expected = archive.inventory(source)
            def corrupt(*args):
                self.copy(*args)
                (Path(args[-1]) / 'partition/log').write_bytes(b'corrupt')
            with patch.object(archive, 'run', side_effect=corrupt):
                with self.assertRaisesRegex(ValueError, 'verification mismatch'):
                    archive.relocate(source, target, expected, lambda *a, **k: None, True)
            self.assertEqual(archive.inventory(source), expected)
            self.assertFalse(target.exists())

    def test_existing_target_is_never_overwritten(self):
        with tempfile.TemporaryDirectory() as directory:
            source, target = self.fixture(Path(directory))
            target.mkdir()
            with patch.object(archive, 'run') as run:
                with self.assertRaises(FileExistsError):
                    archive.relocate(source, target, [], lambda *a, **k: None, True)
                run.assert_not_called()

    def test_wrong_invocation_or_running_workload_blocks_transfer(self):
        invocation = 'a' * 32
        status = ('MainPID=0\nSubState=exited\nInvocationID=' + invocation +
                  '\nResult=success\nExecMainStatus=0')
        with patch.object(archive, 'run', return_value=status):
            with self.assertRaisesRegex(ValueError, 'original benchmark'):
                archive.require_idle('unit', 'b' * 32)
        with patch.object(archive, 'run', side_effect=[status, 'container']):
            with self.assertRaisesRegex(ValueError, 'container'):
                archive.require_idle('unit', invocation)
        with patch.object(archive, 'run', side_effect=[status, '']), patch.object(
                archive.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0)):
            with self.assertRaisesRegex(ValueError, 'Java'):
                archive.require_idle('unit', invocation)
