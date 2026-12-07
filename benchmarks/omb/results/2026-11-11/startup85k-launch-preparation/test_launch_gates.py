"""Local launch-gate regression checks; all cloud operations are simulated."""
import contextlib
import io
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
ROOT = Path(__file__).resolve().parents[5]
FROZEN = ROOT / 'benchmarks/omb/results/2026-11-11/startup-diagnostic-deployment'

class LaunchGates(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.base = self.root / 'benchmarks/omb/results/2026-11-11'
        shutil.copytree(FROZEN, self.base / 'startup-diagnostic-deployment')
        (self.root / '.dev').mkdir()
        shutil.copyfile(ROOT / '.dev/startup-diagnostic-deployment.tar.gz', self.root / '.dev/startup-diagnostic-deployment.tar.gz')
        self.previous = self.root / '.dev/omb-cloud-capacity90k1.json'
        self.previous.write_text(json.dumps(dict(pair_phase='complete', unit='omb-cloud-controller-capacity90k-1.service', controller_invocation='a'*32, pair_invocation='b'*32)))
        self.marker = self.root / '.dev/omb-cloud-startup85k1.json'
        self.calls = []
        self.running = False
        self.low_space = False
        self.install_fails = False

    def compare(self, directories, **kwargs):
        return dict(trial_count=1, trials=[dict(offered_messages_per_second=90000, results={s: dict(measurement=dict(timing_verified=True)) for s in ('kafka','broker')}) for _ in directories])

    def service(self, state, name, invocation):
        return dict(MainPID='1' if self.running else '0', SubState='running' if self.running else 'exited', Result='success', ExecMainStatus='0', InvocationID=invocation)

    def ssh(self, state, args, **kwargs):
        self.calls.append(args)
        if args[:2] == ['python3', '-c']:
            if 'import os; s=os.statvfs' in args[2]:
                if self.low_space:
                    raise subprocess.CalledProcessError(1, args)
            elif self.install_fails:
                raise subprocess.CalledProcessError(1, args)
            return types.SimpleNamespace(stdout=b'{}' if 'input' in kwargs else '')
        if args[:2] == ['sudo','systemd-run']:
            return types.SimpleNamespace(stdout='')
        if args[:2] == ['systemctl','show']:
            return types.SimpleNamespace(stdout='InvocationID='+'c'*32+'\nMainPID=123\nSubState=running\nResult=success\nExecMainStatus=0\n')
        raise AssertionError(args)

    def run_launcher(self):
        modules = dict(remote_client=types.SimpleNamespace(ssh=self.ssh), read_only_collection=types.SimpleNamespace(service=self.service), compare=types.SimpleNamespace(compare=self.compare))
        with patch.dict(sys.modules, modules), contextlib.chdir(self.root), contextlib.redirect_stdout(io.StringIO()):
            runpy.run_path(str(HERE / 'deploy-startup85k1.py'), run_name='__main__')

    def test_running_predecessor_never_contacts_or_records_installation(self):
        self.running = True
        with self.assertRaises(AssertionError): self.run_launcher()
        self.assertEqual(self.calls, [])
        self.assertFalse(self.marker.exists())

    def test_changed_frozen_source_never_contacts_or_records_installation(self):
        p = self.base / 'startup-diagnostic-deployment/server/oci-pair.sh'
        p.write_text(p.read_text()+'\n# unexpected change\n')
        with self.assertRaises(AssertionError): self.run_launcher()
        self.assertEqual(self.calls, [])
        self.assertFalse(self.marker.exists())

    def test_low_space_fails_before_intent_and_installation(self):
        self.low_space = True
        with self.assertRaises(subprocess.CalledProcessError): self.run_launcher()
        self.assertEqual(len(self.calls), 1)
        self.assertFalse(self.marker.exists())

    def test_install_failure_retains_intent_and_never_launches(self):
        self.install_fails = True
        with self.assertRaises(subprocess.CalledProcessError): self.run_launcher()
        self.assertEqual(json.loads(self.marker.read_text())['phase'], 'installation-requested')
        self.assertFalse(any(c[:2]==['sudo','systemd-run'] for c in self.calls))
        self.assertEqual(len(self.calls), 2)

    def test_simulated_success_launches_once_with_frozen_85k_diagnostic_contract(self):
        self.run_launcher()
        launches = [c for c in self.calls if c[:2]==['sudo','systemd-run']]
        self.assertEqual(len(launches), 1)
        command = launches[0]
        self.assertEqual(command[command.index('--rate')+1], '85k')
        self.assertEqual(command[command.index('--order')+1], 'broker-first')
        self.assertIn('--diagnostic-broker-only',command)
        self.assertIn('--diagnostic-timing',command)
        self.assertNotIn('--candidate-pair',command)
        manifest=json.loads((self.base/'startup-diagnostic-deployment/manifest.json').read_text())
        self.assertEqual(command[command.index('--runner-sha256')+1],manifest['hashes']['server/oci-pair.sh'])
        self.assertEqual(command[command.index('--bulk-commit-sha256')+1],manifest['binary_sha256'])
        self.assertEqual(json.loads(self.marker.read_text())['controller_invocation'],'c'*32)
        before=len(self.calls)
        with self.assertRaises(AssertionError): self.run_launcher()
        self.assertEqual(len(self.calls),before)

if __name__ == '__main__': unittest.main()
