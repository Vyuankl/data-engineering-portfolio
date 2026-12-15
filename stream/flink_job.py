"""Aggregate Kafka events in Flink event time with recoverable keyed state."""
import argparse
import json
import os
import sysconfig
import time
from contextlib import closing
from pathlib import Path

from pyflink.common import Configuration, Duration, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.functions import KeyedProcessFunction, MapFunction, RuntimeContext
from pyflink.datastream.output_tag import OutputTag
from pyflink.datastream.state import MapStateDescriptor, ValueStateDescriptor

from stream.store import MINUTE_MS, connect, minute_start, write_stream_window

LATE = OutputTag("late-events", Types.STRING())


class EventTimestamp(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return json.loads(value)["event_ms"]


class DelayTransform(MapFunction):
    def __init__(self, delay_ms):
        self.delay_seconds = delay_ms / 1000

    def map(self, value):
        if self.delay_seconds:
            time.sleep(self.delay_seconds)
        return value


class MinuteAggregation(KeyedProcessFunction):
    def open(self, context: RuntimeContext):
        self.ids = context.get_map_state(MapStateDescriptor("seen-requests", Types.STRING(), Types.BOOLEAN()))
        self.totals = context.get_state(ValueStateDescriptor(
            "window-totals", Types.TUPLE([Types.LONG(), Types.LONG(), Types.LONG()]),
        ))

    def process_element(self, value, ctx):
        event = json.loads(value)
        if event.get("control"):
            return
        window = minute_start(event["event_ms"])
        closes_at = window + MINUTE_MS - 1
        if ctx.timer_service().current_watermark() >= closes_at:
            yield LATE, value
            return
        if self.ids.contains(event["event_id"]):
            return
        self.ids.put(event["event_id"], True)
        requests, input_tokens, output_tokens = self.totals.value() or (0, 0, 0)
        self.totals.update((requests + 1, input_tokens + event["input_tokens"], output_tokens + event["output_tokens"]))
        ctx.timer_service().register_event_time_timer(closes_at)

    def on_timer(self, timestamp, ctx):
        requests, input_tokens, output_tokens = self.totals.value()
        yield json.dumps({
            "window_ms": timestamp - MINUTE_MS + 1, "requests": requests,
            "input_tokens": input_tokens, "output_tokens": output_tokens,
        })
        self.totals.clear()
        self.ids.clear()


class ResultWriter(MapFunction):
    def __init__(self, path, failure_marker):
        self.path = path
        self.failure_marker = failure_marker

    def map(self, value):
        row = json.loads(value)
        # Beam can invoke map on a different thread than the worker lifecycle hooks.
        with closing(connect(self.path)) as connection, connection:
            if "event_id" in row:
                connection.execute(
                    "INSERT OR IGNORE INTO late VALUES (?, ?, ?, ?)",
                    (row["event_id"], row["event_ms"], row["input_tokens"], row["output_tokens"]),
                )
            else:
                write_stream_window(
                    connection, row["window_ms"], row["requests"], row["input_tokens"], row["output_tokens"],
                )
        if self.failure_marker and "window_ms" in row:
            try:
                descriptor = os.open(self.failure_marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            except FileExistsError:
                return value
            with os.fdopen(descriptor, "w") as marker:
                json.dump({"failed_at_epoch": time.time(), "committed_window": row}, marker)
            raise RuntimeError("Intentional single failure after SQLite window commit")
        return value


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bootstrap", default="127.0.0.1:19092")
    p.add_argument("--topic", required=True)
    p.add_argument("--run", type=Path, required=True)
    p.add_argument("--jar", type=Path, default=Path(".runtime/flink-kafka.jar"))
    p.add_argument("--web-port", type=int, default=18081)
    p.add_argument("--delay-ms", type=float, default=0)
    p.add_argument("--fail-after-window-commit", action="store_true")
    p.add_argument("--checkpoint-interval-ms", type=int, default=1000)
    p.add_argument("--python-mode", choices=["process", "thread"], default="thread")
    p.add_argument("--watermark-seconds", type=int, default=10)
    p.add_argument("--parallelism", type=int, default=1)
    args = p.parse_args()
    if (not args.jar.is_file() or args.delay_ms < 0 or args.checkpoint_interval_ms < 1
            or args.watermark_seconds < 0 or args.parallelism < 1):
        p.error("Provide an existing Kafka connector jar and nonnegative experiment settings")
    args.run.mkdir(parents=True, exist_ok=True)

    if args.python_mode == "thread":
        paths = [str(Path.cwd()), sysconfig.get_path("purelib"), os.environ.get("PYTHONPATH")]
        os.environ["PYTHONPATH"] = os.pathsep.join(path for path in paths if path)

    conf = Configuration()
    settings = {
        "rest.bind-address": "127.0.0.1",
        "rest.port": str(args.web_port),
        "rest.bind-port": str(args.web_port),
        "local.start-webserver": "true",
        "state.backend.type": "rocksdb",
        "execution.checkpointing.dir": (args.run / "checkpoints").resolve().as_uri(),
        "execution.checkpointing.externalized-checkpoint-retention": "RETAIN_ON_CANCELLATION",
        "execution.checkpointing.max-concurrent-checkpoints": "1",
        "restart-strategy.type": "fixed-delay",
        "restart-strategy.fixed-delay.attempts": "1",
        "restart-strategy.fixed-delay.delay": "2 s",
        "python.execution-mode": args.python_mode,
        "python.fn-execution.bundle.size": "64",
        "python.fn-execution.bundle.time": "100",
    }
    for key, value in settings.items():
        conf.set_string(key, value)
    conf.set_string("python.executable", os.sys.executable)
    env = StreamExecutionEnvironment.get_execution_environment(conf)
    env.set_parallelism(args.parallelism)
    env.enable_checkpointing(args.checkpoint_interval_ms)
    env.get_config().set_auto_watermark_interval(200)
    env.add_jars(args.jar.resolve().as_uri())

    kafka = (
        KafkaSource.builder().set_bootstrap_servers(args.bootstrap).set_topics(args.topic)
        .set_group_id(f"portfolio-{args.topic}").set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_property("commit.offsets.on.checkpoint", "true")
        .set_value_only_deserializer(SimpleStringSchema()).build()
    )
    watermark = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_seconds(args.watermark_seconds),
    ).with_timestamp_assigner(EventTimestamp())
    raw = env.from_source(kafka, WatermarkStrategy.no_watermarks(), "Kafka source")
    probed = raw.map(
        DelayTransform(args.delay_ms),
        output_type=Types.STRING(),
    ).name("Replay transform").disable_chaining()
    windows = (
        probed.assign_timestamps_and_watermarks(watermark)
        .key_by(lambda raw_value: minute_start(json.loads(raw_value)["event_ms"]), key_type=Types.LONG())
        .process(MinuteAggregation(), output_type=Types.STRING()).name("Event-time aggregation")
    )
    failure_marker = str((args.run / "failure.marker").resolve()) if args.fail_after_window_commit else None
    windows.union(windows.get_side_output(LATE)).map(
        ResultWriter(str((args.run / "results.sqlite").resolve()), failure_marker), output_type=Types.STRING(),
    ).name("Idempotent SQLite writes")
    env.execute(f"Inference replay {args.topic}")


if __name__ == "__main__":
    main()
