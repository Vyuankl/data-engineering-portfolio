import io
import unittest
import zipfile

from reference import compute, cents


class PaymentTest(unittest.TestCase):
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

    def test_currency(self):
        self.assertEqual(cents('0.29'), 29)
        for bad in ('-0.01', '1.001'):
            with self.assertRaises(ValueError):
                cents(bad)
