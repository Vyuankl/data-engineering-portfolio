"""Recompute exact expected windows with Spark and repair discrepancies from source."""
import argparse
import json
import os
import sys
from pathlib import Path

from stream.replay import read_events
from stream.store import connect, replace_window


def reconcile(csv_path, count, run, repair=False):
    from pyspark.sql import SparkSession, functions as F

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

    spark = SparkSession.builder.master("local[2]").appName("inference-reconciliation").config(
        "spark.ui.enabled", "false",
    ).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        events = list(read_events(csv_path, count))
        if len(events) != count:
            raise ValueError(f"Expected {count} source rows, found {len(events)}")
        baseline = spark.createDataFrame(events).withColumn(
            "window_ms", F.expr("event_ms DIV 60000 * 60000"),
        ).groupBy("window_ms").agg(
            F.count("*").alias("requests"),
            F.sum("input_tokens").alias("input_tokens"),
            F.sum("output_tokens").alias("output_tokens"),
        ).collect()
        expected = {r.window_ms: (r.requests, r.input_tokens, r.output_tokens) for r in baseline}
    finally:
        spark.stop()

    connection = connect(run / "results.sqlite")
    try:
        actual = {row[0]: row[1:] for row in connection.execute("SELECT * FROM windows")}
        differences = [
            {"window_ms": key, "expected": expected.get(key), "actual": actual.get(key)}
            for key in sorted(actual.keys() | expected.keys())
            if expected.get(key) != actual.get(key)
        ]
        if repair:
            extra = [item for item in differences if item["expected"] is None]
            if extra:
                raise ValueError("Unexpected windows found. Check the run directory and replay source.")
            with connection:
                for item in differences:
                    replace_window(connection, item["window_ms"], *item["expected"])
        return {
            "source_requests": count,
            "expected_windows": len(expected),
            "differences": differences,
            "late_events": connection.execute("SELECT COUNT(*) FROM late").fetchone()[0],
            "repaired_windows": len(differences) if repair else 0,
        }
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path)
    parser.add_argument("--count", type=int, required=True)
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--repair", action="store_true")
    args = parser.parse_args()
    if not (args.run / "results.sqlite").exists():
        parser.error("The run contains no Flink results")
    report = reconcile(args.csv, args.count, args.run, args.repair)
    print(json.dumps(report, indent=2))
    if report["differences"] and not args.repair:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
