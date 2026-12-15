import unittest
from datetime import datetime, timezone

from stream.replay import parse_record
from warehouse.source import quarter_url, utc_cutoff


class Contracts(unittest.TestCase):
    def test_replay_has_stable_id_and_utc_event_time(self):
        event = parse_record(
            "azure-code-2024", 1,
            {"TIMESTAMP": "2024-05-10 00:00:00.009930+00:00", "ContextTokens": "2162", "GeneratedTokens": "5"},
        )
        self.assertEqual(event["event_id"], "azure-code-2024:1")
        self.assertEqual(event["event_ms"], 1715299200009)
        self.assertEqual((event["input_tokens"], event["output_tokens"]), (2162, 5))

    def test_quarter_and_exclusive_cutoff(self):
        self.assertTrue(quarter_url("2025q1").endswith("/2025q1.zip"))
        with self.assertRaises(ValueError):
            quarter_url("2025q5")
        self.assertEqual(utc_cutoff("2025-05-31"), datetime(2025, 6, 1, tzinfo=timezone.utc))
