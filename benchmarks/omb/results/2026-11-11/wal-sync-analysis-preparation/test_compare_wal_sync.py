"""Synthetic comparison-contract tests; never benchmark evidence."""
import hashlib
import json
import unittest
import compare_wal_sync as module
import compare_commit_delay
import test_compare_commit_delay


class WalSyncTests(unittest.TestCase):
    def setUp(self):
        fixture = test_compare_commit_delay.CommitDelayTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.old, self.new, self.root = fixture.old, fixture.new, fixture.root
        self.manifests = []
        digest = hashlib.sha256(b'fixture').hexdigest()
        for path, method in ((self.old, 'fdatasync'), (self.new, 'open_datasync')):
            (path/'storage.txt').write_text('0.1.18|on|on|on|t|t\n16|t\n')
            settings = 'off|on|16MB|'+method+'|on|on|on'
            (path/'wal-settings.txt').write_text(settings)
            (path/'wal-settings-after-restart.txt').write_text(settings)
            (path/'java.txt').write_text('openjdk version "17.0.21.0.3" fixture')
            (path/'gateway-sha256.txt').write_text(digest)
            instrument = json.loads((path/'instrumentation.json').read_text())
            instrument['wal_sync_method'] = method
            (path/'instrumentation.json').write_text(json.dumps(instrument))
            for phase in ('before', 'after'):
                target = path/f'diagnostic-stats-{phase}.json'
                snapshot = json.loads(target.read_text())
                snapshot.update(commit_delay='0', commit_siblings='5')
                target.write_text(json.dumps(snapshot))
            manifest = dict(binary_sha256=digest, sql_version='0.1.18', java='17.0.21.0.3', hashes={
                'server/oci-pair.sh':digest, 'server/sample-server.py':digest,
                'client/run.sh':digest, 'sql/pg_broker--0.1.17--0.1.18.sql':digest})
            (path/'pg_broker--0.1.17--0.1.18.sql').write_text('fixture')
            target = self.root/(path.name+'-manifest.json')
            target.write_text(json.dumps(manifest))
            self.manifests.append(target)

    def compare(self):
        return module.compare(self.old, self.new, *self.manifests)

    def test_preserves_overload_and_diagnostic_scope(self):
        report = self.compare()
        self.assertEqual(report['candidate_publish_rate_ratio'], 1)
        self.assertEqual(report['candidate']['publish_delay_p99_us'], 60000255)
        self.assertIn('not Kafka parity', report['scope'])

    def test_rejects_contract_drift(self):
        for filename, value, error in (
            ('client-broker/run.sh', 'changed', 'configuration differs'),
            ('pg_broker--0.1.17--0.1.18.sql', 'changed', 'captured SQL'),
            ('gateway-sha256.txt', 'changed', 'binary differs'),
            ('runner.sh', 'changed', 'unreviewed'),
            ('broker-limits.txt', '/candidate-db 0,1 1\n/candidate-gateway 0,1 1\n', 'resource limits'),
            ('wal-settings-after-restart.txt', 'off|on|16MB|fdatasync|on|on|on', 'across restart'),
            ('wal-settings.txt', 'off|on|16MB|open_datasync|off|on|on', 'durability'),
        ):
            with self.subTest(filename=filename):
                target = self.new/filename
                original = target.read_bytes()
                try:
                    target.write_text(value)
                    with self.assertRaisesRegex(ValueError, error): self.compare()
                finally: target.write_bytes(original)

    def test_rejects_reused_store(self):
        (self.new/'broker-limits.txt').write_bytes((self.old/'broker-limits.txt').read_bytes())
        with self.assertRaisesRegex(ValueError, 'stores reused'): self.compare()

    def test_rejects_manifest_source_drift(self):
        target = self.manifests[1]
        manifest = json.loads(target.read_text())
        manifest['hashes']['client/run.sh'] = 'changed'
        target.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(ValueError, 'frozen client'): self.compare()

    def test_default_inspection_stays_fdatasync(self):
        digest = hashlib.sha256(b'fixture').hexdigest()
        with self.assertRaisesRegex(ValueError, 'durability'):
            compare_commit_delay.inspect(self.new, 0, sources={'runner.sh':digest}, sql_version='0.1.18')

    def test_rejects_unrecorded_method(self):
        target = self.new/'instrumentation.json'
        value = json.loads(target.read_text()); del value['wal_sync_method']
        target.write_text(json.dumps(value))
        with self.assertRaisesRegex(ValueError, 'explicitly recorded'): self.compare()

    def test_combined_timers_preserve_sync_cost_and_missing_evidence(self):
        snapshot = dict(seconds=10, wal_timing_enabled=True, wal=dict(
            wal_write=20, wal_sync=0, wal_write_time=40, wal_sync_time=0))
        observation = dict(database_lifetime=snapshot)
        result = module.wal_io_cost(observation, 'open_datasync')
        self.assertEqual(result['write_and_sync_total_ms'], 40)
        self.assertEqual(result['write_and_sync_ms_per_wal_write'], 2)
        snapshot['wal'].update(wal_sync=20, wal_write_time=10, wal_sync_time=30)
        self.assertEqual(module.wal_io_cost(observation, 'fdatasync')['write_and_sync_total_ms'], 40)
        snapshot['wal']['wal_write'] = 0
        self.assertIsNone(module.wal_io_cost(observation, 'fdatasync')['write_and_sync_ms_per_wal_write'])
        snapshot['wal_timing_enabled'] = False
        self.assertIsNone(module.wal_io_cost(observation, 'fdatasync')['write_and_sync_total_ms'])
