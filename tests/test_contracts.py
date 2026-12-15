import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock

from stream.demo import broker_offsets, publish_end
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

    def test_kafka_lag_counts_every_partition_and_uncommitted_offsets(self):
        admin = Mock()
        reader = Mock()
        reader.get_watermark_offsets.side_effect = [(0, 10), (0, 20), (0, 30)]
        offsets = [SimpleNamespace(topic="trace", partition=2, offset=27),
                   SimpleNamespace(topic="trace", partition=0, offset=10),
                   SimpleNamespace(topic="trace", partition=1, offset=-1001)]
        admin.list_consumer_group_offsets.return_value = {
            "lab": Mock(**{"result.return_value.topic_partitions": offsets}),
        }
        self.assertEqual(broker_offsets(admin, reader, "lab", "trace", 3), (60, 37, [
            {"partition": 0, "end": 10, "committed": 10, "lag": 0},
            {"partition": 1, "end": 20, "committed": 0, "lag": 20},
            {"partition": 2, "end": 30, "committed": 27, "lag": 3},
        ]))

    def test_end_marker_reaches_each_partition(self):
        producer = Mock(**{"flush.return_value": 0})
        publish_end(producer, "trace", {"event_id": "_end", "control": True}, 3)
        self.assertEqual([call.kwargs["partition"] for call in producer.produce.call_args_list], [0, 1, 2])
