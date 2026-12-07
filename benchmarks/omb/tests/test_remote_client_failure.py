import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import test_compare
import remote_client


class RemoteFailureTests(unittest.TestCase):
    def run_case(self, retained):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            state=dict(unit='omb-client-fixture.service',invocation='original',phase='running',preflight=False,label='fixture')
            (root/'control.json').write_text(json.dumps(state))
            if retained:(root/'artifacts').mkdir()
            status='LoadState=loaded\nActiveState=failed\nSubState=failed\nResult=exit-code\nExecMainStatus=1\nInvocationID=original\n'
            replies=[subprocess.CompletedProcess([],0,stdout=status)]
            if not retained:replies.append(subprocess.CalledProcessError(255,['ssh']))
            with patch('sys.argv',['remote','collect',directory]),patch.object(remote_client,'ssh',side_effect=replies) as ssh:
                with self.assertRaises(RuntimeError if retained else subprocess.CalledProcessError):remote_client.main()
                self.assertTrue(all(call.args[1][:2]!=['sudo','systemd-run'] for call in ssh.call_args_list))
            after=json.loads((root/'control.json').read_text())
            self.assertEqual(after['invocation'],'original')
            if retained:
                self.assertEqual(after['terminal_failure']['InvocationID'],'original')
                self.assertEqual(after['phase'],'failed')
            else:self.assertNotIn('terminal_failure',after)

    def test_retained_failed_run_has_durable_terminal_marker(self):self.run_case(True)
    def test_failed_evidence_download_does_not_claim_retained_terminal_evidence(self):self.run_case(False)
