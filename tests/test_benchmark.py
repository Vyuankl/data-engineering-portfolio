"""Correctness checks for SQL performance comparisons need every measured run."""
import unittest

from warehouse.benchmark import validate_equivalent_results


class BenchmarkValidation(unittest.TestCase):
    def test_equal_runs_in_both_queries_are_accepted(self):
        samples = [{"rows": 3, "amount": "125.00000000"}] * 5
        validate_equivalent_results({name: {"measured_runs": samples} for name in ("computed_year", "date_range")})

    def test_earlier_computed_query_difference_is_rejected(self):
        report = {
            "computed_year": {"measured_runs": [{"rows": 2, "amount": "90"}, {"rows": 3, "amount": "125"}]},
            "date_range": {"measured_runs": [{"rows": 3, "amount": "125"}]},
        }
        with self.assertRaisesRegex(ValueError, "computed_year"):
            validate_equivalent_results(report)

    def test_date_range_amount_difference_is_rejected(self):
        report = {
            "computed_year": {"measured_runs": [{"rows": 3, "amount": "125"}]},
            "date_range": {"measured_runs": [{"rows": 3, "amount": "126"}]},
        }
        with self.assertRaisesRegex(ValueError, "date_range"):
            validate_equivalent_results(report)

    def test_query_without_measured_runs_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "No measured"):
            validate_equivalent_results({"computed_year": {"measured_runs": []}})
