"""The higher offered load changes only workload name/rate, not client behavior."""
import os
from pathlib import Path
import subprocess
import unittest

ROOT=Path(__file__).resolve().parents[1]


class CapacityWorkloadTests(unittest.TestCase):
    def test_append_plan_pair_accepts_both_orders_but_rejects_mixed_modes(self):
        source=(ROOT/'oci-pair.sh').read_text()
        prefix=source[:source.index('python3 - "$external_client"')]
        env={k:v for k,v in os.environ.items() if not k.startswith('OMB_')}
        env.update(OMB_SQL_VERSION='0.1.18',OMB_EXTERNAL_CLIENT='1',OMB_CANDIDATE_PAIR='1',
                   OMB_GATEWAY_PATH='/home/ubuntu/candidate-fixture/pg-broker-gateway',
                   OMB_GATEWAY_SHA256='a'*64,OMB_APPEND_PLAN_VARIANT='cached')
        for order in ('broker-first','kafka-first'):
            for change,expected in (({},0),({'OMB_APPEND_PLAN_VARIANT':'default'},0),
                                    ({'OMB_CANDIDATE_PAIR':'0'},2),
                                    ({'OMB_DIAGNOSTIC_BROKER_ONLY':'1'},2),
                                    ({'OMB_DIAGNOSTIC_TIMING':'1'},2),
                                    ({'OMB_DIAGNOSTIC_COMMIT_DELAY_US':'500'},2),
                                    ({'OMB_WAL_SYNC_METHOD':'open_datasync'},2),
                                    ({'OMB_SQL_VERSION':'0.1.7'},2),
                                    ({'OMB_EXTERNAL_CLIENT':'0'},2),
                                    ({'OMB_GATEWAY_SHA256':''},2)):
                with self.subTest(order=order,change=change):
                    result=subprocess.run(['bash','-c',prefix,'runner','fixture','85k',order,'off'],env=env|change,capture_output=True,text=True)
                    self.assertEqual(result.returncode,expected,result.stderr)

    def test_real_diagnostic_runner_prefix_preserves_safety_boundaries(self):
        source=(ROOT/'oci-pair.sh').read_text()
        prefix=source[:source.index('python3 - "$external_client"')]
        env={k:v for k,v in os.environ.items() if not k.startswith('OMB_')}
        env.update(OMB_SQL_VERSION='0.1.18',OMB_EXTERNAL_CLIENT='1',
                   OMB_DIAGNOSTIC_BROKER_ONLY='1',OMB_DIAGNOSTIC_TIMING='1')
        for rate in ('85k','90k','95k','100k'):
            for change,order,expected in (({},'broker-first',0),({},'kafka-first',2),
                                         ({'OMB_EXTERNAL_CLIENT':'0'},'broker-first',2),
                                         ({'OMB_CANDIDATE_PAIR':'1'},'broker-first',2)):
                with self.subTest(rate=rate,change=change,order=order):
                    result=subprocess.run(['bash','-c',prefix,'runner','fixture',rate,order,'off'],env=env|change,capture_output=True,text=True)
                    self.assertEqual(result.returncode,expected,result.stderr)
        for rate in ('75k','110k'):
            result=subprocess.run(['bash','-c',prefix,'runner','fixture',rate,'broker-first','off'],env=env,capture_output=True,text=True)
            self.assertEqual(result.returncode,2,result.stderr)

    def test_real_runner_wal_sync_experiment_is_diagnostic_only(self):
        source=(ROOT/'oci-pair.sh').read_text()
        prefix=source[:source.index('python3 - "$external_client"')]
        env={k:v for k,v in os.environ.items() if not k.startswith('OMB_')}
        env.update(OMB_SQL_VERSION='0.1.18',OMB_EXTERNAL_CLIENT='1',
                   OMB_DIAGNOSTIC_BROKER_ONLY='1',OMB_DIAGNOSTIC_TIMING='1',OMB_WAL_SYNC_METHOD='open_datasync')
        for changes,expected in (({},0),({'OMB_WAL_SYNC_METHOD':'fdatasync'},0),
                                 ({'OMB_WAL_SYNC_METHOD':'off'},2),
                                 ({'OMB_DIAGNOSTIC_TIMING':'0'},2),
                                 ({'OMB_DIAGNOSTIC_BROKER_ONLY':'0'},2),
                                 ({'OMB_DIAGNOSTIC_COMMIT_DELAY_US':'500'},2),
                                 ({'OMB_CANDIDATE_PAIR':'1'},2)):
            with self.subTest(changes=changes):
                result=subprocess.run(['bash','-c',prefix,'runner','fixture','85k','broker-first','off'],env=env|changes,capture_output=True,text=True)
                self.assertEqual(result.returncode,expected,result.stderr)

    def test_intermediate_rates_preserve_full_workload(self):
        source=(ROOT/'100k.yaml').read_text()
        for rate in ('90k','95k'):
            with self.subTest(rate=rate):
                expected=source.replace('name: 100k-', f'name: {rate}-').replace('producerRate: 100000', f'producerRate: {rate[:-1]}000')
                self.assertEqual((ROOT/f'{rate}.yaml').read_text(), expected)

    def test_110k_preserves_full_duration_and_all_other_workload_fields(self):
        source=(ROOT/'100k.yaml').read_text()
        self.assertEqual((ROOT/'110k.yaml').read_text(), source.replace('name: 100k-', 'name: 110k-').replace('producerRate: 100000', 'producerRate: 110000'))
        self.assertIn('testDurationMinutes: 15\n', source)

    def test_real_runner_prefix_accepts_110k_only_with_candidate_contract(self):
        source=(ROOT/'oci-pair.sh').read_text()
        prefix=source[:source.index('python3 - "$external_client"')]
        env={k:v for k,v in os.environ.items() if not k.startswith('OMB_')}
        env.update(OMB_SQL_VERSION='0.1.18',OMB_CANDIDATE_PAIR='1',OMB_EXTERNAL_CLIENT='1',
                   OMB_GATEWAY_PATH='/home/ubuntu/candidate-fixture/pg-broker-gateway',OMB_GATEWAY_SHA256='a'*64)
        for rate in ('90k', '95k', '110k'):
            for change,expected in (({},0),({'OMB_DIAGNOSTIC_BROKER_ONLY':'1'},2),({'OMB_GATEWAY_SHA256':''},2)):
                with self.subTest(rate=rate,change=change):
                    result=subprocess.run(['bash','-c',prefix,'runner','fixture',rate,'kafka-first','off'],env=env|change,capture_output=True,text=True)
                    self.assertEqual(result.returncode,expected,result.stderr)

    def test_extension_variants_require_isolated_diagnostic_contract(self):
        source=(ROOT/'oci-pair.sh').read_text()
        prefix=source[:source.index('python3 - "$external_client"')]
        env={k:v for k,v in os.environ.items() if not k.startswith('OMB_')}
        env.update(OMB_SQL_VERSION='0.1.18',OMB_EXTERNAL_CLIENT='1',
                   OMB_DIAGNOSTIC_BROKER_ONLY='1',OMB_DIAGNOSTIC_TIMING='1',OMB_APPEND_PLAN_VARIANT='cached')
        for changes,expected in (({},0),({'OMB_APPEND_PLAN_VARIANT':'default'},0),
                                 ({'OMB_APPEND_PLAN_VARIANT':'/tmp/arbitrary.so'},2),
                                 ({'OMB_DIAGNOSTIC_TIMING':'0'},2),({'OMB_SQL_VERSION':'0.1.7'},2),
                                 ({'OMB_WAL_SYNC_METHOD':'open_datasync'},2),
                                 ({'OMB_DIAGNOSTIC_COMMIT_DELAY_US':'500'},2),({'OMB_CANDIDATE_PAIR':'1'},2)):
            with self.subTest(changes=changes):
                result=subprocess.run(['bash','-c',prefix,'runner','fixture','85k','broker-first','off'],env=env|changes,capture_output=True,text=True)
                self.assertEqual(result.returncode,expected,result.stderr)
