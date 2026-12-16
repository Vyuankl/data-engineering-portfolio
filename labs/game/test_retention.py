import unittest
from io import StringIO

from retention import analyze, decompose, load


class RetentionTest(unittest.TestCase):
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
