import copy
import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location('series', Path(__file__).with_name('compare-series.py'))
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class SeriesTests(unittest.TestCase):
    def test_order_is_observed_not_assumed(self):
        runs = [dict(label='cached', stores=['cache-db','cache-gw'],
                     start='2026-11-10T12:00:00+00:00',end='2026-11-10T12:20:00+00:00'),
                dict(label='default', stores=['default-db','default-gw'],
                     start='2026-11-10T12:21:00+00:00',end='2026-11-10T12:41:00+00:00')]
        self.assertEqual(module.validate_runs(runs[::-1]),['cached','default'])
        for field,value,message in [('stores',['cache-db'],'storage reused'),
                                    ('start','2026-11-10T12:19:00+00:00','overlap'),
                                    ('end','2026-11-10T12:00:00+00:00','invalid'),
                                    ('end','2026-11-10T12:41:00','invalid')]:
            modified=copy.deepcopy(runs);modified[1][field]=value
            with self.subTest(field=field,value=value),self.assertRaisesRegex(ValueError,message):
                module.validate_runs(modified)

    def test_first_pair_preserves_both_full_measurements(self):
        result=module.series(Path('benchmarks/omb/results/2026-11-11'),1)
        self.assertEqual(result['chronological_order'],['spiplan-default85k-1','spiplan-cached85k-1'])
        comparison=result['pairs'][0]['comparison']
        self.assertEqual(comparison['reference']['measurement']['samples'],90)
        self.assertEqual(comparison['candidate']['measurement']['samples'],90)
        self.assertEqual(comparison['candidate']['backlog_max'],21194)
        self.assertEqual(comparison['reference']['publish_delay_p99_us'],3900527)

    def test_missing_trials_are_not_silently_skipped(self):
        import tempfile
        with tempfile.TemporaryDirectory() as temp:
            base=Path('benchmarks/omb/results/2026-11-11').resolve()
            for name in ('spi-plan-deployment','spiplan-default85k-1','spiplan-cached85k-1'):
                (Path(temp)/name).symlink_to(base/name, target_is_directory=True)
            with self.assertRaises(FileNotFoundError):module.series(temp,2)
        with self.assertRaises(ValueError):module.series('.',0)


if __name__ == '__main__':
    unittest.main()
