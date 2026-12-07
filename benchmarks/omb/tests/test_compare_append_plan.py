import unittest
import compare_append_plan as module
import test_compare_wal_sync
import test_cloud_controller


class AppendPlanComparison(unittest.TestCase):
    def setUp(self):
        fixture = test_compare_wal_sync.WalSyncTests()
        fixture.setUp(); self.addCleanup(fixture.doCleanups)
        self.old, self.new, self.manifest = fixture.old, fixture.new, fixture.manifests[0]
        for path, variant in ((self.old, 'default'), (self.new, 'cached')):
            (path/'append-plan-variant.txt').write_text(variant)
            for name in ('extension-binary.txt', 'extension-after-restart.txt'):
                (path/name).write_text(module.LIBRARIES[variant])
            for name in ('wal-settings.txt', 'wal-settings-after-restart.txt'):
                (path/name).write_text('off|on|16MB|fdatasync|on|on|on')

    def compare(self):
        return module.compare(self.old, self.new, self.manifest)

    def test_keeps_delay_censoring_visible(self):
        report = self.compare()
        self.assertEqual(report['candidate']['publish_delay_p99_us'], 60000255)
        self.assertEqual(report['candidate_publish_rate_ratio'], 1)
        self.assertIn('Not repeatability', report['scope'])
        self.assertEqual(module.LIBRARIES, test_cloud_controller.module.APPEND_PLAN_LIBRARIES)

    def test_rejects_wrong_build_and_configuration_drift(self):
        for filename, value, message in (
            ('extension-after-restart.txt', module.LIBRARIES['default'], 'extension library'),
            ('extension-binary.txt', 'unreviewed', 'extension library'),
            ('append-plan-variant.txt', 'image', 'variant differs'),
            ('wal-settings-after-restart.txt', 'off|on|16MB|open_datasync|on|on|on', 'durability'),
            ('client-broker/run.sh', 'different', 'configuration differs'),
            ('gateway-sha256.txt', 'different', 'gateway differs'),
            ('pg_broker--0.1.17--0.1.18.sql', 'different', 'SQL differs'),
            ('broker-limits.txt', (self.old/'broker-limits.txt').read_text(), 'stores reused'),
        ):
            with self.subTest(filename=filename):
                path=self.new/filename; original=path.read_bytes()
                try:
                    path.write_text(value)
                    with self.assertRaisesRegex(ValueError,message): self.compare()
                finally:path.write_bytes(original)
