"""Replay a prefix of Azure's published inference trace."""
import argparse
import csv
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

AZURE_URL = (
    "https://github.com/Azure/AzurePublicDataset/releases/download/dataset-llm-2024/"
    "AzureLLMInferenceTrace_code_1week.csv"
)


def parse_record(dataset, row_number, row):
    instant = datetime.fromisoformat(row["TIMESTAMP"])
    if instant.tzinfo is None:
        raise ValueError(f"Timestamp missing timezone on row {row_number}")
    return {
        "event_id": f"{dataset}:{row_number}",
        "event_ms": (instant.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc))
        // timedelta(milliseconds=1),
        "input_tokens": int(row["ContextTokens"]),
        "output_tokens": int(row["GeneratedTokens"]),
    }


def read_events(path, count):
    from itertools import islice

    with path.open(newline="") as source:
        for number, row in enumerate(islice(csv.DictReader(source), count), 1):
            yield parse_record("azure-code-2024", number, row)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--topic", required=True)
    parser.add_argument("--count", type=int, default=20_000)
    parser.add_argument("--speed", type=float, default=0, help="0 sends without pacing")
    parser.add_argument("--inject", action="store_true", help="Inject a duplicate and one deliberately late record")
    args = parser.parse_args()
    if args.count < 1 or args.speed < 0:
        parser.error("count must be positive and speed non-negative")

    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": args.bootstrap, "enable.idempotence": True})
    errors = []
    first = None
    start = time.monotonic()
    sent = 0

    def send(event):
        nonlocal sent
        payload = json.dumps(event, separators=(",", ":")).encode()
        while True:
            try:
                producer.produce(
                    args.topic, key=event["event_id"].encode(), value=payload,
                    on_delivery=lambda error, _: errors.append(str(error)) if error else None,
                )
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
        sent += 1

    for event in read_events(args.csv, args.count):
        first = first or event
        if args.speed:
            deadline = start + (event["event_ms"] - first["event_ms"]) / (args.speed * 1000)
            time.sleep(max(0, deadline - time.monotonic()))
        if args.inject and event is first:
            continue
        send(event)
        if args.inject and sent == 1:
            send(event)
    if args.inject and first is not None:
        # The running consumer has time to emit a watermark before the held record arrives.
        producer.flush(30)
        time.sleep(2)
        send(first)
    remaining = producer.flush(30)
    if remaining or errors or not sent:
        raise SystemExit(f"Replay failed. Pending={remaining}, errors={errors[:3]}, sent={sent}")
    print(json.dumps({"topic": args.topic, "sent": sent, "injected": args.inject}))


if __name__ == "__main__":
    main()
