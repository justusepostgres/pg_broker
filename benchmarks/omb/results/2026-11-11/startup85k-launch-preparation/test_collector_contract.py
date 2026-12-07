"""Synthetic collector-contract tests; never benchmark or cloud evidence."""
import ast
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[4]
sys.path.insert(0,str(ROOT/'benchmarks/omb'))
from summarize import summarize
from measurement import verify_measurement

class CollectorContract(unittest.TestCase):
 def setUp(self):
  temp=tempfile.TemporaryDirectory();self.addCleanup(temp.cleanup)
  self.p=Path(temp.name)/'synthetic'
  shutil.copytree(ROOT/'benchmarks/omb/results/2026-11-04/queryreset-1',self.p)
  frozen=ROOT/'benchmarks/omb/results/2026-11-11/startup-diagnostic-deployment'
  for actual,source in [('runner.sh','server/oci-pair.sh'),('sample-server.py','server/sample-server.py'),('broker.json.workload.yaml','client/85k.yaml')]:
   shutil.copyfile(frozen/source,self.p/actual)
  client=self.p/'client-broker'
  for actual,source in [('runner.sh','client/client-workload.sh'),('run.sh','client/run.sh'),('execute.py','client/execute.py'),('summarize.py','client/summarize.py')]:
   shutil.copyfile(frozen/source,client/actual)
  # Relabel only the temporary fixture to exercise validation. It is never saved as a measured run.
  data=json.loads((self.p/'broker.json').read_text());data['workload']='85k-1-topic-16-partitions-1kb'
  (self.p/'broker.json').write_text(json.dumps(data))
  for suffix in ('','.workload.yaml'):
   shutil.copyfile(self.p/f'broker.json{suffix}',client/f'result.json{suffix}')
  (client/'java.txt').write_text('openjdk version "17.0.21.0.3" 2026-10-24\n')
  tree=ast.parse((HERE/'collect-cloud-startup85k1.py').read_text())
  fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='compare')
  scope=dict(Path=Path,json=json,hashlib=hashlib,summarize=summarize,verify_measurement=verify_measurement)
  exec(compile(ast.Module(body=[fn],type_ignores=[]),'<collector-function>','exec'),scope)
  self.verify=scope['compare']
 def check(self):return self.verify([self.p])
 def test_synthetic_complete_contract(self):
  result=self.check();self.assertIn('no matched comparison or acceptance',result['scope'])
 def test_wrong_result_workload_rejected(self):
  p=self.p/'broker.json';d=json.loads(p.read_text());d['workload']='100k-1-topic-16-partitions-1kb';p.write_text(json.dumps(d))
  with self.assertRaises(AssertionError):self.check()
 def test_partial_measurement_rejected(self):
  for p in [self.p/'broker.json.log',self.p/'client-broker/result.json.log']:
   p.write_text(p.read_text().replace('Starting benchmark traffic (15m)','Starting benchmark traffic (1m)'))
  with self.assertRaises(ValueError):self.check()
 def test_running_client_rejected(self):
  p=self.p/'client-broker/service-status.txt';p.write_text(p.read_text().replace('SubState=exited','SubState=running'))
  with self.assertRaises(AssertionError):self.check()
 def test_sampling_errors_rejected(self):
  p=self.p/'sampling-complete.json';d=json.loads(p.read_text());d['sample_errors']=1;p.write_text(json.dumps(d))
  with self.assertRaises(AssertionError):self.check()
 def test_changed_migration_rejected(self):
  p=self.p/'pg_broker--0.1.17--0.1.18.sql';p.write_text(p.read_text()+'\n-- changed\n')
  with self.assertRaises(AssertionError):self.check()
 def test_changed_driver_rejected(self):
  p=self.p/'broker.json.driver.yaml';p.write_text(p.read_text().replace('acks=all','acks=1'))
  with self.assertRaises(AssertionError):self.check()

if __name__=='__main__':unittest.main()
