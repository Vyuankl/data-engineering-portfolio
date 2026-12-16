"""Opt-in Spark integration tests use small explicit fixtures for time boundaries."""
import os
import sys
import unittest
from datetime import date, datetime, timezone
from unittest.mock import patch


@unittest.skipUnless(os.environ.get("RUN_SPARK_TESTS") == "1", "Set RUN_SPARK_TESTS=1 to start local Spark")
class AsOfSpark(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        os.environ["PYSPARK_PYTHON"] = sys.executable
        cls.spark = SparkSession.builder.master("local[2]").appName("sec-as-of-regression").config(
            "spark.ui.enabled", "false",
        ).config("spark.sql.session.timeZone", "UTC").getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def facts(self, instants):
        return self.spark.createDataFrame([
            (1952853, "Revenue", date(2024, 12, 31), 4, "USD", stamp, f"filing-{i}", amount)
            for i, (stamp, amount) in enumerate(instants)
        ], "cik long, tag string, period_end date, quarters int, unit string, "
           "accepted_at timestamp, accession string, amount long")

    def query(self, frame, day):
        from warehouse.lakehouse import as_of
        with patch("warehouse.lakehouse.published_tables", return_value=(frame, None, {})):
            return as_of(self.spark, day, 1952853, "Revenue").collect()

    def test_future_revision_is_filtered_before_latest_selection(self):
        frame = self.facts([
            (datetime(2025, 4, 15, 12, tzinfo=timezone.utc), 100),
            (datetime(2025, 5, 20, 12, tzinfo=timezone.utc), 90),
        ])
        self.assertEqual([r.amount for r in self.query(frame, "2025-04-30")], [100])
        self.assertEqual([r.amount for r in self.query(frame, "2025-05-31")], [90])

    def test_new_york_end_of_day_is_exclusive_across_dst(self):
        frame = self.facts([
            (datetime(2025, 3, 10, 3, 59, 59, tzinfo=timezone.utc), 100),
            (datetime(2025, 3, 10, 4, 0, 0, tzinfo=timezone.utc), 90),
        ])
        self.assertEqual([r.amount for r in self.query(frame, "2025-03-09")], [100])
        self.assertEqual([r.amount for r in self.query(frame, "2025-03-10")], [90])

    def test_latest_is_determined_by_disclosure_time(self):
        from warehouse.lakehouse import latest_rows
        # Newer disclosure is listed first, an older disclosure is ingested later.
        frame = self.facts([
            (datetime(2025, 5, 20, 12, tzinfo=timezone.utc), 90),
            (datetime(2025, 4, 15, 12, tzinfo=timezone.utc), 100),
        ])
        self.assertEqual(latest_rows(frame).first().amount, 90)
