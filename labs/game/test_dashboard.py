import json
import unittest
from pathlib import Path

import dashboard


class DashboardTest(unittest.TestCase):
    def setUp(self):
        self.report = json.loads(Path(__file__).with_name('run.json').read_text())

    def test_eight_contrasts_from_verified_counts(self):
        rows = dashboard.model(self.report)
        self.assertEqual(list(rows), ['0', '1', '30', '40'])
        for threshold, row in rows.items():
            source = self.report['descriptive_only_min_rounds'][threshold]
            self.assertEqual(row['d7'], source['d7'])
            self.assertEqual(row['d1']['rates'], [source['counts'][arm]['d1'] / source['counts'][arm]['players']
                                                  for arm in ('gate_30', 'gate_40')])
        self.assertEqual(rows['0']['d1'], self.report['d1'])
        self.assertAlmostEqual(rows['40']['d7']['delta_pp'], -1.78093825)
        html = dashboard.render(self.report)
        self.assertNotIn('simulated_mix', html)
        self.assertNotIn('@@ROWS@@', html)
        self.assertNotIn('fetch(', html)

    def test_empty_arm_is_not_zero_retention(self):
        segment = self.report['descriptive_only_min_rounds']['40']
        segment['counts']['gate_40'] = dict.fromkeys(segment['counts']['gate_40'], 0)
        segment['d7'] = None
        self.assertIsNone(dashboard.model(self.report)['40']['d1'])

    def test_bad_evidence_is_not_rendered(self):
        self.report['descriptive_only_min_rounds']['30']['d7']['delta_pp'] = 100
        with self.assertRaises(ValueError):
            dashboard.render(self.report)
        self.setUp()
        self.report['different_cells'] = 1
        with self.assertRaises(ValueError):
            dashboard.render(self.report)
