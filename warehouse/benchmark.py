"""Measure equivalent SEC facts queries with and without Iceberg partition pruning."""
import argparse
import json
from statistics import median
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


def median_measurement(samples, key):
    return round(median(sample[key] for sample in samples if not sample["warmup"]), 3)


def validate_equivalent_results(report):
    """Reject measurements if either SQL changes result across measured runs."""
    expected = None
    for label, result in report.items():
        if not result["measured_runs"]:
            raise ValueError(f"No measured query results for {label}")
        for sample in result["measured_runs"]:
            actual = (sample["rows"], sample["amount"])
            if expected is None:
                expected = actual
            elif actual != expected:
                raise ValueError(f"Equivalent query expressions produced different results in {label}")


def run(root, jar, year, repeats=5, warmups=1):
    with warehouse_lock(root):
        spark = spark_session(root, jar, "local[2]")
        context = spark.sparkContext
        log = root / "spark-events" / context.applicationId
        labels = {
            "computed_year": f"date_format(period_end, 'yyyy') = '{year:04}'",
            "date_range": f"period_end >= DATE '{year:04}-01-01' AND period_end < DATE '{year+1:04}-01-01'",
        }
        samples = defaultdict(list)
        try:
            for iteration in range(repeats + warmups):
                order = list(labels)
                if iteration % 2:
                    order.reverse()
                for label in order:
                    group = f"{label}-{iteration}"
                    context.setJobGroup(group, group)
                    query = spark.sql(f"SELECT COUNT(*) AS rows, SUM(amount) AS amount FROM {FACT} WHERE {labels[label]}")
                    started = time.monotonic()
                    row = query.first()
                    samples[label].append({
                        "group": group, "warmup": iteration < warmups,
                        "rows": row["rows"], "amount": str(row.amount),
                        "elapsed_seconds": round(time.monotonic() - started, 3),
                        "physical_plan": query._jdf.queryExecution().executedPlan().toString(),
                    })
        finally:
            spark.stop()
        io_metrics = event_metrics(log)
        report = {}
        for label, runs in samples.items():
            for sample in runs:
                sample.update(io_metrics.get(sample["group"], {}))
            measured = [sample for sample in runs if not sample["warmup"]]
            report[label] = {
                "rows": measured[-1]["rows"],
                "amount": measured[-1]["amount"],
                "physical_plan": measured[-1]["physical_plan"],
                "warmup_runs": warmups,
                "measured_runs": measured,
                "median_elapsed_seconds": median_measurement(runs, "elapsed_seconds"),
                "median_input_bytes": median_measurement(runs, "input_bytes"),
                "median_input_records": median_measurement(runs, "input_records"),
            }
    validate_equivalent_results(report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("run/sec"))
    parser.add_argument("--jar", type=Path, default=Path(".runtime/iceberg.jar"))
    parser.add_argument("--year", type=int, default=2024)
    parser.add_argument("--repeats", type=int, default=5, help="Measured runs per query after warmup")
    parser.add_argument("--warmups", type=int, default=1)
    args = parser.parse_args()
    if not 1900 <= args.year <= 2099 or args.repeats < 1 or args.warmups < 0:
        parser.error("Provide a valid year, at least one measured run, and a nonnegative warmup count")
    print(json.dumps(run(args.root, args.jar, args.year, args.repeats, args.warmups), indent=2))


if __name__ == "__main__":
    main()
