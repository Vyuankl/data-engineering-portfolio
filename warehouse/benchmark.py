"""Measure equivalent SEC facts queries with and without Iceberg partition pruning."""
import argparse
import json
import time
from collections import defaultdict
from pathlib import Path

from warehouse.lakehouse import FACT, spark_session, warehouse_lock


def event_metrics(log):
    groups = {}
    inputs = defaultdict(lambda: {"bytes": 0, "records": 0})
    with log.open() as stream:
        for line in stream:
            event = json.loads(line)
            if event["Event"] == "SparkListenerJobStart":
                label = (event.get("Properties") or {}).get("spark.jobGroup.id")
                if label:
                    for stage in event["Stage IDs"]:
                        groups[stage] = label
            elif event["Event"] == "SparkListenerTaskEnd":
                if event.get("Task End Reason", {}).get("Reason") != "Success":
                    continue
                metrics = event.get("Task Metrics", {}).get("Input Metrics") or {}
                entry = inputs[event["Stage ID"]]
                entry["bytes"] += metrics.get("Bytes Read", 0)
                entry["records"] += metrics.get("Records Read", 0)
    result = defaultdict(lambda: {"input_bytes": 0, "input_records": 0})
    for stage, label in groups.items():
        result[label]["input_bytes"] += inputs[stage]["bytes"]
        result[label]["input_records"] += inputs[stage]["records"]
    return result


def run(root, jar, year):
    with warehouse_lock(root):
        spark = spark_session(root, jar, "local[2]")
        context = spark.sparkContext
        log = root / "spark-events" / context.applicationId
        report = {}
        try:
            predicates = {
                "computed_year": f"date_format(period_end, 'yyyy') = '{year:04}'",
                "date_range": f"period_end >= DATE '{year:04}-01-01' AND period_end < DATE '{year+1:04}-01-01'",
            }
            for label, predicate in predicates.items():
                context.setJobGroup(label, label)
                query = spark.sql(f"SELECT COUNT(*) AS rows, SUM(amount) AS amount FROM {FACT} WHERE {predicate}")
                started = time.monotonic()
                row = query.first()
                report[label] = {
                    "rows": row["rows"], "amount": str(row.amount),
                    "elapsed_seconds": round(time.monotonic() - started, 3),
                    "physical_plan": query._jdf.queryExecution().executedPlan().toString(),
                }
        finally:
            spark.stop()
        for label, metrics in event_metrics(log).items():
            if label in report:
                report[label].update(metrics)
    plain, pruned = (report[key] for key in ("computed_year", "date_range"))
    if (plain["rows"], plain["amount"]) != (pruned["rows"], pruned["amount"]):
        raise ValueError("Equivalent query expressions produced different results")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("run/sec"))
    parser.add_argument("--jar", type=Path, default=Path(".runtime/iceberg.jar"))
    parser.add_argument("--year", type=int, default=2024)
    args = parser.parse_args()
    if not 1900 <= args.year <= 2099:
        parser.error("year must be between 1900 and 2099")
    print(json.dumps(run(args.root, args.jar, args.year), indent=2))


if __name__ == "__main__":
    main()
