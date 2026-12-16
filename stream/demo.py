"""Run a real Kafka/Flink lab and record recovery and reconciliation evidence."""
import argparse
import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from stream.replay import read_events
from stream.store import MINUTE_MS, minute_start


def records(run):
    db = run / "results.sqlite"
    if not db.is_file():
        return 0, 0
    try:
        with closing(sqlite3.connect(db)) as conn:
            return tuple(conn.execute(
                "SELECT (SELECT COUNT(*) FROM windows), (SELECT COUNT(*) FROM late)",
            ).fetchone())
    except sqlite3.OperationalError:
        return 0, 0


def window_write_count(run, minute):
    with closing(sqlite3.connect(run / "results.sqlite")) as connection:
        row = connection.execute("SELECT writes FROM window_writes WHERE window_ms = ?", (minute,)).fetchone()
        return row[0] if row else 0


def rest(port, path):
    with urlopen(f"http://127.0.0.1:{port}{path}", timeout=3) as response:
        return json.load(response)


def available_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def publish(producer, topic, rows, partition=None):
    errors = []
    for row in rows:
        while True:
            try:
                producer.produce(
                    topic, key=row["event_id"], value=json.dumps(row, separators=(",", ":")),
                    partition=-1 if partition is None else partition,
                    on_delivery=lambda error, _: errors.append(str(error)) if error else None,
                )
                break
            except BufferError:
                producer.poll(0.1)
                if errors:
                    raise RuntimeError(f"Kafka delivery failed: {errors[:3]}")
        producer.poll(0)
    if producer.flush(20) or errors:
        raise RuntimeError(f"Kafka delivery failed: {errors[:3]}")


def publish_end(producer, topic, marker, partitions):
    for partition in range(partitions):
        publish(producer, topic, [marker], partition)


def broker_offsets(admin, reader, group, topic, partitions):
    future = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group)], request_timeout=2)[group]
    committed = {p.partition: max(0, p.offset) for p in future.result().topic_partitions if p.topic == topic}
    offsets = []
    for partition in range(partitions):
        _, end = reader.get_watermark_offsets(TopicPartition(topic, partition), timeout=2)
        offset = committed.get(partition, 0)
        offsets.append({"partition": partition, "end": end, "committed": offset, "lag": max(0, end - offset)})
    return sum(row["end"] for row in offsets), sum(row["committed"] for row in offsets), offsets


def offsets_at_target(sample, target_offsets):
    committed = {
        row["partition"]: row["committed"]
        for row in sample["partition_offsets"]
    }
    return all(committed.get(row["partition"]) == row["end"] for row in target_offsets)


def read_sample(port, topic, admin, reader, partitions):
    group = f"portfolio-{topic}"
    jobs = rest(port, "/jobs/overview")["jobs"]
    if not jobs:
        return None
    job = jobs[0]
    path = f"/jobs/{job['jid']}"
    checkpoints = rest(port, f"{path}/checkpoints")
    latest_restore = checkpoints["latest"].get("restored")
    latest_complete = checkpoints["latest"].get("completed")
    restored = checkpoints["counts"].get("restored", int(bool(latest_restore)))
    details = rest(port, path)
    metrics = []
    for vertex in details["vertices"]:
        for subtask in range(vertex["parallelism"]):
            try:
                values = rest(port, f"{path}/vertices/{vertex['id']}/subtasks/{subtask}/metrics?"
                                    "get=backPressuredTimeMsPerSecond,busyTimeMsPerSecond")
            except URLError:
                continue
            metrics.append({
                "operator": vertex["name"], "subtask": subtask,
                **{row["id"]: float(row["value"]) for row in values if row["value"] != "NaN"},
            })
    end, offset, per_partition = broker_offsets(admin, reader, group, topic, partitions)
    return {
        "captured_at_epoch": time.time(), "state": job["state"], "job_id": job["jid"], "kafka_end_offset": end,
        "kafka_committed_offset": offset, "committed_lag": sum(row["lag"] for row in per_partition),
        "partition_offsets": per_partition,
        "checkpoints_completed": checkpoints["counts"]["completed"], "checkpoints_restored": restored,
        "restored_checkpoint": latest_restore,
        "latest_completed_checkpoint_id": latest_complete["id"] if latest_complete else None,
        "operators": metrics,
    }


def stop(process):
    if process.poll() is None:
        os.killpg(process.pid, signal.SIGTERM)
        try:
            process.wait(15)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(5)


def run_experiment(args, events):
    args.run.mkdir(parents=True, exist_ok=False)
    topic = f"portfolio-{args.mode}-{time.time_ns()}"
    admin = AdminClient({"bootstrap.servers": args.bootstrap})
    admin.create_topics([NewTopic(topic, args.partitions, 1)])[topic].result(timeout=12)
    producer = Producer({"bootstrap.servers": args.bootstrap, "enable.idempotence": True})
    reader = Consumer({"bootstrap.servers": args.bootstrap, "group.id": f"inspect-{topic}", "enable.auto.commit": False})
    port = available_port()
    recovery = args.mode == "recovery"
    late = args.mode == "late"
    argv = [
        sys.executable, "-m", "stream.flink_job", "--bootstrap", args.bootstrap,
        "--topic", topic, "--run", str(args.run), "--web-port", str(port),
        "--python-mode", args.python_mode, "--parallelism", str(args.partitions),
    ]
    if recovery:
        argv += ["--fail-after-window-commit", "--checkpoint-interval-ms", "20000"]
    if args.mode == "backpressure":
        argv += ["--delay-ms", str(args.delay_ms)]
    samples = []
    boundary = {}

    def wait_for(process, condition, limit):
        deadline = time.monotonic() + limit
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError(f"Flink exited {process.returncode}. See {args.run / 'flink.log'}")
            try:
                sample = read_sample(port, topic, admin, reader, args.partitions)
            except (OSError, URLError, KafkaException, TimeoutError):
                sample = None
            if sample:
                samples.append(sample)
                if sample["state"] == "FAILED":
                    raise RuntimeError(f"Flink job failed. See {args.run / 'flink.log'}")
                if condition(sample):
                    return sample
            time.sleep(0.6)
        raise TimeoutError(f"Condition unmet after {limit}s. See {args.run / 'flink.log'}")

    with (args.run / "flink.log").open("w") as log:
        process = subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            wait_for(process, lambda row: row["state"] == "RUNNING" and
                             (recovery or row["checkpoints_completed"] >= 1), 100)
            expected_windows = len({minute_start(row["event_ms"]) for row in events})
            end_control = {
                "event_id": "_end", "event_ms": max(row["event_ms"] for row in events) + MINUTE_MS + 11_000,
                "control": True,
            }
            print(f"Kafka topic {topic}, input {len(events)} source records, mode={args.mode}", flush=True)
            started = time.monotonic()
            if recovery:
                first_minute = minute_start(events[0]["event_ms"])
                before_close = [event for event in events if minute_start(event["event_ms"]) == first_minute]
                remaining = [event for event in events if minute_start(event["event_ms"]) != first_minute]
                publish(producer, topic, before_close)
                _, _, before_close_offsets = broker_offsets(
                    admin, reader, f"portfolio-{topic}", topic, args.partitions,
                )
                checkpoint_offsets = [
                    {"partition": row["partition"], "end": row["end"]}
                    for row in before_close_offsets
                ]
                current = wait_for(
                    process,
                    lambda row: row["latest_completed_checkpoint_id"] is not None
                    and offsets_at_target(row, checkpoint_offsets),
                    75,
                )
                checkpoint = current["latest_completed_checkpoint_id"]
                close_first = {"event_id": "_close_first", "event_ms": first_minute + MINUTE_MS + 11_000, "control": True}
                publish_end(
                    producer, topic,
                    {**close_first, "event_id": "_close_first"},
                    args.partitions,
                )
                restored = wait_for(
                    process,
                    lambda row: (row["restored_checkpoint"] or {}).get("id") == checkpoint
                    and records(args.run)[0] >= 1 and window_write_count(args.run, first_minute) >= 2,
                    55,
                )
                failure = json.loads((args.run / "failure.marker").read_text())
                sink_commits = window_write_count(args.run, first_minute)
                if failure["committed_window"]["window_ms"] != first_minute or sink_commits != 2:
                    raise RuntimeError("Expected one failed commit and one replay commit for the first window")
                boundary = {
                    "checkpoint_before_close": checkpoint,
                    "checkpoint_kafka_offset": current["kafka_committed_offset"],
                    "checkpoint_partition_offsets": checkpoint_offsets,
                    "window_closing_control_offsets": checkpoint_offsets,
                    "window_closing_control_offset": sum(row["end"] for row in checkpoint_offsets),
                    "restored_checkpoint": restored["restored_checkpoint"]["id"],
                    "latest_completed_checkpoint_at_observation": restored["latest_completed_checkpoint_id"],
                    "window_ms": first_minute,
                    "sink_commits_for_window": sink_commits,
                }
                publish(producer, topic, remaining)
                publish_end(producer, topic, end_control, args.partitions)
            else:
                payload = events[1:] if late else events
                if args.mode == "duplicate":
                    payload = [events[0], *events]
                publish(producer, topic, payload)
                publish_end(producer, topic, end_control, args.partitions)
            _, _, final_offsets = broker_offsets(
                admin, reader, f"portfolio-{topic}", topic, args.partitions,
            )
            final_targets = [
                {"partition": row["partition"], "end": row["end"]}
                for row in final_offsets
            ]
            wait_for(
                process, lambda row: records(args.run)[0] == expected_windows
                and offsets_at_target(row, final_targets) and row["committed_lag"] == 0, 180,
            )
            elapsed = time.monotonic() - started
            if late:
                publish(producer, topic, [events[0]])
                _, _, late_offsets = broker_offsets(
                    admin, reader, f"portfolio-{topic}", topic, args.partitions,
                )
                late_targets = [
                    {"partition": row["partition"], "end": row["end"]}
                    for row in late_offsets
                ]
                wait_for(process, lambda row: records(args.run)[1] == 1
                         and offsets_at_target(row, late_targets), 25)
        finally:
            (args.run / "metrics.json").write_text(json.dumps(samples, indent=2) + "\n")
            try:
                if samples:
                    job_id = samples[-1]["job_id"]
                    try:
                        exceptions = rest(port, f"/jobs/{job_id}/exceptions")
                    except OSError as error:
                        exceptions = {"collection_error": str(error)}
                    (args.run / "exceptions.json").write_text(json.dumps(exceptions, indent=2) + "\n")
            finally:
                try:
                    stop(process)
                finally:
                    reader.close()
    failed_at = args.run / "failure.marker"
    restored = [row for row in samples if row["state"] == "RUNNING" and row["checkpoints_restored"]]
    failure = json.loads(failed_at.read_text()) if failed_at.is_file() else None
    recovery_seconds = round(restored[0]["captured_at_epoch"] - failure["failed_at_epoch"], 2) if restored and failure else None
    report = {
        "mode": args.mode, "topic": topic, "python_mode": args.python_mode,
        "source_events": len(events), "partitions": args.partitions, "flink_parallelism": args.partitions,
        "injected_delay_ms": args.delay_ms if args.mode == "backpressure" else 0,
        "publish_to_checkpoint_drain_seconds": round(elapsed, 2),
        "source_events_per_drain_second": round(len(events) / elapsed, 1),
        "final_partition_offsets": samples[-1]["partition_offsets"],
        "peak_committed_lag": max(row["committed_lag"] for row in samples),
        "peak_backpressure_ms_per_second": max(
            (op.get("backPressuredTimeMsPerSecond", 0) for row in samples for op in row["operators"]), default=0,
        ),
        "restored_checkpoints": max(row["checkpoints_restored"] for row in samples),
        "running_observed_seconds_after_failure": recovery_seconds,
        "windows": records(args.run)[0], "late_events": records(args.run)[1],
        "failure": failure, "replay_boundary": boundary or None,
    }
    (args.run / "experiment.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2), flush=True)


def main():
    from stream.reconcile import reconcile

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["normal", "recovery", "late", "backpressure", "duplicate"])
    parser.add_argument("--csv", type=Path, default=Path(".runtime/azure-code-prefix.csv"))
    parser.add_argument("--count", type=int, default=6_000)
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--python-mode", choices=["process", "thread"], default="thread")
    parser.add_argument("--partitions", type=int, default=1, help="Kafka partitions and Flink parallelism")
    parser.add_argument("--delay-ms", type=float, default=2, help="Per-event delay in backpressure mode")
    args = parser.parse_args()
    if args.count < 2_000:
        parser.error("Use at least 2,000 events for the recovery and backpressure experiment")
    if not 1 <= args.partitions <= 8 or not 0 <= args.delay_ms <= 10:
        parser.error("Use 1–8 partitions and a delay of 0–10 ms")
    if args.partitions != 1 and args.mode == "late":
        parser.error("The controlled late-event scenario requires one partition")
    events = list(read_events(args.csv, args.count))
    if len(events) != args.count:
        parser.error(f"Expected {args.count} events, found {len(events)}")
    run_experiment(args, events)

    before = reconcile(args.csv, args.count, args.run)
    outcome = {"before_repair": before}
    if args.mode == "late":
        if before["late_events"] != 1 or len(before["differences"]) != 1:
            raise RuntimeError(f"Expected one late event and one affected window: {before}")
        outcome["repair"] = reconcile(args.csv, args.count, args.run, repair=True)
        outcome["after_repair"] = reconcile(args.csv, args.count, args.run)
        outcome["repair_repeat"] = reconcile(args.csv, args.count, args.run, repair=True)
        passed = not outcome["after_repair"]["differences"] and outcome["repair_repeat"]["repaired_windows"] == 0
    else:
        passed = not before["differences"] and before["late_events"] == 0
    (args.run / "reconciliation.json").write_text(json.dumps(outcome, indent=2) + "\n")
    print(json.dumps(outcome, indent=2))
    if not passed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
