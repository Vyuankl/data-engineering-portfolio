import io
import unittest
import zipfile
import reference
import run

from reference import compute, cents


class PaymentTest(unittest.TestCase):
    def test_same_boundaries_do_not_prove_ledger_equivalence(self):
        state = dict(cursor=103877, wallets=103877, transfers=103877, legs=207754)
        report = dict(after_restart=state, ledger_sha256='a' * 64, sources={'payments': 'fixed'},
                      stage_seconds={'recovery': 2.5})
        other = {**report, 'stage_seconds': {'recovery': 7.3}}
        run.compare(report, other)
        for change in (dict(ledger_sha256='f' * 64), dict(sources={}), dict(after_restart={})):
            with self.assertRaisesRegex(RuntimeError, 'mismatch'):
                run.compare(report, {**other, **change})

    def test_signed_gaps_do_not_cancel(self):
        report = reference.gap_profile([1, -1, 2, -100, 101, -101])
        self.assertEqual(report['bands']['one_cent'], dict(orders=2, above=1, below=1, abs_cents=2, net_cents=0))
        self.assertEqual(report['bands']['two_to_100']['net_cents'], -98)
        self.assertEqual(report['bands']['over_100']['abs_cents'], 202)
        self.assertEqual(report['top10_abs_cents'], 306)
        self.assertEqual(reference.gap_profile(iter(range(1, 12)))['top10_abs_cents'], 65)
        self.assertEqual(reference.gap_profile(iter([1, -1, 0])), reference.gap_profile([1, -1]))
        self.assertEqual(reference.gap_profile([]), dict(bands={}, top10_abs_cents=0))

    def test_crash_boundary_checks_each_table(self):
        run.verify_boundary(5000, '5000|5000|5000|10000')
        for state in ('5001|5000|5000|10000', '5000|4999|5000|10000',
                      '5000|5000|5001|10000', '5000|5000|5000|9999'):
            with self.assertRaisesRegex(RuntimeError, 'boundary'):
                run.verify_boundary(5000, state)

    def test_split_and_missing(self):
        with zipfile.ZipFile(io.BytesIO(), 'w') as archive:
            archive.writestr('olist_orders_dataset.csv', 'order_id,order_status\n1,delivered\n2,canceled\n3,shipped\n4,delivered\n')
            archive.writestr('olist_order_items_dataset.csv', 'order_id,price,freight_value\n1,3,1\n1,6,0\n3,1,0\n4,1,0\n')
            archive.writestr('olist_order_payments_dataset.csv', 'order_id,payment_value\n1,6\n1,4\n2,1\n4,1.01\n')
            result = compute(archive)
        self.assertEqual(result['orders'], dict(matched=1, items_only=1, payments_only=1, amount_gap=1))
        self.assertEqual(result['amounts_cents']['naive_inner_paid'], 2101)
        self.assertEqual(result['amounts_cents']['matched_keys_paid'], 1101)
        self.assertEqual(result['gaps_by_status'][0]['abs_cents'], 1)
        self.assertEqual(result['gap_profile']['top10_abs_cents'], 1)

    def test_currency(self):
        self.assertEqual(cents('0.29'), 29)
        for bad in ('-0.01', '1.001'):
            with self.assertRaises(ValueError):
                cents(bad)
