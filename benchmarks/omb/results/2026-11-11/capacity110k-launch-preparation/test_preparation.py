import ast
import hashlib
import json
from pathlib import Path
import runpy
import shutil
import sys
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path('benchmarks/omb').resolve()))
import remote_client
import read_only_collection
PREP=Path(__file__).resolve().parent
BASE=PREP.parent


def verifier():
    tree=ast.parse((PREP/'collect.py').read_text()); namespace={}
    nodes=[node for node in tree.body if isinstance(node,(ast.Import,ast.ImportFrom,ast.FunctionDef))]
    exec(compile(ast.Module(body=nodes,type_ignores=[]),'<collector>','exec'),namespace)
    return namespace['compare']


class PreparationTests(unittest.TestCase):
    def test_collector_checks_complete_pair_and_rejects_drift(self):
        with tempfile.TemporaryDirectory() as temporary:
            p=Path(temporary)/'synthetic-pair'
            shutil.copytree('benchmarks/omb/results/2026-11-10/jdk21-85k-3',p)
            (p/'runner.sh').write_bytes((BASE/'spi-plan-matched-deployment/server/oci-pair.sh').read_bytes())
            # Synthetic fixture only: historical wrappers predate the 90k/95k
            # allowlist. Supply the frozen proposed wrappers and their provenance.
            for system in ('kafka','broker'):
                client=p/('client-'+system);checksums=[]
                for actual,source in [('runner.sh','client-workload.sh'),('run.sh','run.sh'),('execute.py','execute.py'),('summarize.py','summarize.py')]:
                    data=(BASE/'spi-plan-matched-deployment/client'/source).read_bytes()
                    (client/actual).write_bytes(data)
                    checksums.append(hashlib.sha256(data).hexdigest()+'  /synthetic/'+actual+'\n')
                (client/'script-checksums.txt').write_text(''.join(checksums))
            # Synthetic contract fixture; rate data remains historical and is
            # never published as a measured 110k result.
            for workload in p.rglob('*.workload.yaml'):
                workload.write_bytes((BASE/'spi-plan-matched-deployment/client/110k.yaml').read_bytes())
            (p/'append-plan-variant.txt').write_text('default')
            for name in ('extension-binary.txt','extension-after-restart.txt'):
                (p/name).write_text('6cb0bce459ca32035f45105e6d974df2574258696088a51307ec5634c2ddc7d3  /opt/pgsql/lib/pg_broker.so\n')
            (p/'wal-settings-after-restart.txt').write_text('off|on|16MB|fdatasync|on|on|on')
            report=verifier()([p])
            self.assertFalse(report['at_least_three_trials'])
            for name,value in [('extension-after-restart.txt','wrong'),
                               ('client-kafka/run.sh','modified client'),
                               ('broker.json.driver.yaml','modified producer settings'),
                               ('broker.json.workload.yaml','shortened workload'),
                               ('order.txt','broker-first')]:
                target=p/name;original=target.read_bytes()
                try:
                    target.write_text(value)
                    with self.subTest(name=name),self.assertRaises((AssertionError,ValueError)):
                        verifier()([p])
                finally:target.write_bytes(original)
            (p/'instrumentation.json').write_text('{"acceptance_run":false}')
            with self.assertRaises(AssertionError):verifier()([p])

    def test_pending_third_pair_blocks_before_network_or_mutation(self):
        read=Path.read_text; original_open=Path.open
        def pending(path,*args,**kwargs):
            if path.name=='omb-cloud-spiplan-cached85k3.json':return '{"pair_phase":"observing"}'
            return read(path,*args,**kwargs)
        def read_only(path,mode='r',*args,**kwargs):
            if any(flag in mode for flag in ('w','a','x','+')):raise AssertionError('unexpected mutation')
            return original_open(path,mode,*args,**kwargs)
        with patch.object(Path,'read_text',pending),patch.object(Path,'open',read_only),patch.object(remote_client,'ssh') as ssh,patch.object(read_only_collection,'service') as service:
            with self.assertRaisesRegex(AssertionError,'^$'):runpy.run_path(str(PREP/'deploy.py'))
            ssh.assert_not_called();service.assert_not_called()

    def test_capacity_probe_uses_default_library_and_full_110k_workload(self):
        source=(PREP/'deploy.py').read_text()
        tree=ast.parse(source)
        launch=[node for node in ast.walk(tree) if isinstance(node,ast.List)
                and any(isinstance(v,ast.Constant) and v.value=='systemd-run' for v in node.elts)]
        self.assertEqual(len(launch),1)
        values=[v.value if isinstance(v,ast.Constant) else None for v in launch[0].elts]
        for flag,expected in [('--rate','110k'),('--append-plan-variant','default'),('--order','kafka-first')]:
            self.assertEqual(values[values.index(flag)+1],expected)
        self.assertIn('--candidate-pair',values)
        self.assertNotIn('--diagnostic-timing',values)
        self.assertNotIn('125*1024**3',source)
        self.assertEqual(source.count('150*1024**3'),2)
        workload=(BASE/'spi-plan-matched-deployment/client/110k.yaml').read_text()
        self.assertIn('producerRate: 110000',workload)
        self.assertIn('testDurationMinutes: 15',workload)

    def test_prepared_sources_match_reviewed_digests(self):
        hashes=json.loads((PREP/'source-hashes.json').read_text())
        self.assertEqual(set(hashes),{'deploy.py','collect.py'})
        for name,digest in hashes.items():self.assertEqual(hashlib.sha256((PREP/name).read_bytes()).hexdigest(),digest)

    def test_workflow_observation_timeout_never_replays_launch(self):
        original=Path.read_text
        def marker(path,*args,**kwargs):
            if path.name=='omb-cloud-capacity110k-default1.json':
                return json.dumps(dict(unit='original-controller',controller_invocation='original-id',label='fixture'))
            return original(path,*args,**kwargs)
        with patch.object(Path,'read_text',marker),patch.object(Path,'write_text') as write,patch.object(subprocess,'run') as run,patch.object(read_only_collection,'service',return_value={'MainPID':'42'}),patch.object(remote_client,'ssh',return_value=subprocess.CompletedProcess([],1,stdout='')) as ssh,patch.object(time,'monotonic',side_effect=[0,1,200]),patch.object(time,'sleep'):
            with self.assertRaisesRegex(AssertionError,'pair observation expired'):
                runpy.run_path(str(PREP/'run.py'))
            run.assert_called_once_with([sys.executable,str(PREP/'deploy.py')],check=True)
            ssh.assert_called_once();write.assert_not_called()

    def test_workflow_rejects_unreviewed_launcher_before_running_it(self):
        original=Path.read_bytes
        def changed(path):
            if path==PREP/'deploy.py':return original(path)+b'\n# changed\n'
            return original(path)
        with patch.object(Path,'read_bytes',changed),patch.object(subprocess,'run') as run:
            with self.assertRaisesRegex(AssertionError,'reviewed sequence source changed'):
                runpy.run_path(str(PREP/'run.py'))
            run.assert_not_called()


if __name__=='__main__':unittest.main()
