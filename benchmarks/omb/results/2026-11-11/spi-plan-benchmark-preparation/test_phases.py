import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location('phases', Path(__file__).with_name('analyze-phases.py'))
phases = importlib.util.module_from_spec(spec)
spec.loader.exec_module(phases)


class PhaseTests(unittest.TestCase):
    def test_midnight_is_resolved_from_both_snapshots(self):
        for clock, expected in [('23:59:00.000','2026-11-10'),('00:01:00.000','2026-11-11')]:
            start,end = phases.bounds(clock+' INFO Starting benchmark traffic (15m)', 900,
                                     '2026-11-10T23:58:00+00:00','2026-11-11T00:20:00+00:00')
            self.assertEqual(str(start.date()),expected)
            self.assertEqual((end-start).total_seconds(),900)

    def test_missing_duplicate_or_unenclosed_measurement_is_rejected(self):
        line = '12:00:00.000 INFO Starting benchmark traffic (15m)'
        for log in ('',line+'\n'+line,line):
            with self.subTest(log=log),self.assertRaises(ValueError):
                phases.bounds(log,900,'2026-11-10T11:58:00+00:00','2026-11-10T12:10:00+00:00')

    def test_complete_control_keeps_full_period_and_all_samples(self):
        p = Path('benchmarks/omb/results/2026-11-11/spiplan-default85k-1')
        report = phases.summarize(p)
        self.assertEqual([x['period'] for x in report['periods']],['full','first_half','second_half'])
        full,first,last = report['periods']
        self.assertEqual(full['analysis']['samples'],453)
        self.assertEqual(full['start'],first['start'])
        self.assertEqual(full['end'],last['end'])
        self.assertEqual(first['end'],last['start'])
        self.assertEqual(full['analysis']['sample_errors'],0)


if __name__ == '__main__':
    unittest.main()
