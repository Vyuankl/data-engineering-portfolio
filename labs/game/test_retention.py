import unittest
from dataclasses import replace
from io import StringIO

import retention
import doris_lab
from retention import analyze, decompose, load


class RetentionTest(unittest.TestCase):
    def test_doris_rejects_wrong_overlap_missing_and_repeated_arm(self):
        expected = {'gate_30': dict(players=3, d1=2, d7=1, both=1, d7_without_d1=0),
                    'gate_40': dict(players=2, d1=0, d7=2, both=0, d7_without_d1=2)}
        rows = [('gate_40', 2, 0, 2, 0, 2), ('gate_30', 3, 2, 1, 1, 0)]
        doris_lab.verify(rows, expected)
        for invalid in (rows[:1], rows + rows, [rows[0], ('gate_30', 3, 2, 1, 0, 1)]):
            with self.assertRaisesRegex(ValueError, 'cohort'):
                doris_lab.verify(invalid, expected)

    def test_reject_partial_stream_load(self):
        result = dict(Status='Success', NumberLoadedRows=10, NumberTotalRows=10, NumberFilteredRows=0,
                      NumberUnselectedRows=0)
        doris_lab.check_load(result, 10)
        for change in (dict(Status='Publish Timeout'), dict(NumberLoadedRows=9), dict(NumberFilteredRows=1)):
            with self.assertRaisesRegex(ValueError, 'Stream Load'):
                doris_lab.check_load({**result, **change}, 10)

    def test_shards_reordered_repeated_and_sparse(self):
        players = {index * 100003: ('gate_30' if index % 2 else 'gate_40', index, index % 2, index % 3 == 0)
                   for index in range(1, 131)}
        blocks = retention.partition(players, 7)
        reverse = retention.partition(dict(reversed(list(players.items()))), 7)
        self.assertEqual(blocks, reverse)
        merged = retention.combine([*reversed(blocks), blocks[0]], len(players))
        self.assertEqual(merged, retention.build_index(players))
        self.assertEqual(retention.shard_audit(players, 7)['replayed_blocks'], 1)

    def test_missing_or_mixed_snapshot_rejected(self):
        players = {11: ('gate_30', 30, 0, 0), 32: ('gate_40', 42, 1, 1)}
        blocks = retention.partition(players, 2)
        changed = retention.partition({**players, 11: ('gate_30', 30, 0, 1)}, 2)
        with self.assertRaisesRegex(ValueError, 'coverage'):
            retention.combine([blocks[0], blocks[0]], 2)
        with self.assertRaisesRegex(ValueError, 'snapshot'):
            retention.combine([changed[0], blocks[1]], 2)
        with self.assertRaisesRegex(ValueError, 'conflicting'):
            retention.combine([*blocks, replace(blocks[0], size=2)], 2)
        for key in ('gate_40', 'd7'):
            masks = {**blocks[0].masks, key: 1 if key == 'gate_40' else 2}
            with self.assertRaisesRegex(ValueError, 'masks'):
                retention.combine([replace(blocks[0], masks=masks), blocks[1]], 2)
        self.assertEqual(retention.shard_audit(players, 2)['unsafe_union_players'], 1)

    def players(self, rows):
        return load(StringIO('userid,version,sum_gamerounds,retention_1,retention_7\n' + rows))

    def test_bitmap_and_sql_agree_across_word_boundary(self):
        players, duplicates = self.players(''.join(
            f'{index * 100001},gate_{30 if index % 2 else 40},{index},{index % 3 == 0},{index % 4 == 0}\n'
            for index in range(1, 201)))
        result = analyze(players)
        self.assertEqual(result['groups']['gate_40']['d7'], 50)
        self.assertEqual(result['groups']['gate_40']['d7_without_d1'], 34)
        self.assertEqual(result['groups']['gate_30']['players'], 100)
        self.assertEqual(duplicates, 0)

    def test_repeat_and_conflict(self):
        row = '11,gate_30,0,False,TRUE\n'
        control = '12,gate_40,2,TRUE,TRUE\n'
        self.assertEqual(self.players(row * 2 + control)[1], 1)
        with self.assertRaisesRegex(ValueError, 'both experiment arms'):
            self.players(row)
        for change in ['11,gate_40,0,False,TRUE', '11,gate_30,0,?,TRUE', '11,gate_30,-1,False,TRUE']:
            with self.assertRaises(ValueError):
                self.players(row + control + change)

    def test_simpson_reversal(self):
        result = decompose({'organic': (90, 72), 'ads': (10, 1)},
                           {'organic': (10, 9), 'ads': (90, 18)})
        self.assertAlmostEqual(result['within_pp'], 10)
        self.assertAlmostEqual(result['mix_pp'], -56)
        self.assertAlmostEqual(result['delta_pp'], -46)
        with self.assertRaises(ValueError):
            decompose({'new': (5, 1)}, {'old': (10, 8)})


if __name__ == '__main__':
    unittest.main()
