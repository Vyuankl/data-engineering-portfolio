"""Build and query the SEC point-in-time warehouse with Spark and Iceberg."""
import argparse
import fcntl
import json
import os
import sys
import time
from contextlib import contextmanager
from pathlib import Path

from warehouse.source import utc_cutoff

FACT = "sec.financial.facts"
LATEST = "sec.financial.latest"
BATCHES = "sec.financial.batches"
PUBLICATION_COLUMNS = ("publish_version", "fact_snapshot_id", "latest_snapshot_id")
KEY = ["cik", "tag", "period_end", "quarters", "unit"]
RAW_KEY = ["accession", *KEY]
FIELDS = [
    *RAW_KEY, "company", "form", "filing_period", "filed_date", "accepted_at",
    "taxonomy", "amount", "source_quarter", "archive_sha256",
]
SCHEMA = """
    accession STRING, cik LONG, tag STRING, period_end DATE, quarters INT, unit STRING,
    company STRING, form STRING, filing_period DATE, filed_date DATE, accepted_at TIMESTAMP,
    taxonomy STRING, amount DECIMAL(38, 8), source_quarter STRING, archive_sha256 STRING
"""


@contextmanager
def warehouse_lock(root):
    root.mkdir(parents=True, exist_ok=True)
    with (root / "warehouse.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def spark_session(root, jar, master, metastore_uri=None):
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

    builder = (
        SparkSession.builder.appName("sec-point-in-time-warehouse").master(master)
        .config("spark.jars", str(jar.resolve()))
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.sec", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.sec.type", "hive" if metastore_uri else "hadoop")
        .config("spark.sql.catalog.sec.warehouse", (root / "iceberg").resolve().as_uri())
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "true")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", (root / "spark-events").resolve().as_uri())
    )
    if metastore_uri:
        builder = builder.config("spark.sql.catalog.sec.uri", metastore_uri)
    (root / "spark-events").mkdir(parents=True, exist_ok=True)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def initialize(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS sec.financial")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {FACT} ({SCHEMA}) USING iceberg PARTITIONED BY (years(period_end))")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {LATEST} ({SCHEMA}) USING iceberg PARTITIONED BY (years(period_end))")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {BATCHES}
        (quarter STRING, archive_sha256 STRING, source_url STRING,
         accepted_facts LONG, updated_keys LONG, completed_at TIMESTAMP,
         publish_version LONG, fact_snapshot_id LONG, latest_snapshot_id LONG) USING iceberg""")
    missing = [f"{name} LONG" for name in PUBLICATION_COLUMNS if name not in spark.table(BATCHES).columns]
    if missing:
        spark.sql(f"ALTER TABLE {BATCHES} ADD COLUMNS ({', '.join(missing)})")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS sec.financial.submissions
        (accession STRING, cik LONG, company STRING, form STRING, filing_period DATE,
         filed_date DATE, accepted_at TIMESTAMP, source_quarter STRING, archive_sha256 STRING)
        USING iceberg PARTITIONED BY (years(filing_period))""")


def read_batch(spark, batch, manifest):
    from pyspark.sql import functions as F

    def read(name):
        return spark.read.options(header="true", sep="\t", escape='"').csv(str(batch / name))

    submissions = read("sub.txt").selectExpr(
        "adsh accession", "cast(cik as bigint) cik", "name company", "form",
        "to_date(period, 'yyyyMMdd') filing_period", "to_date(filed, 'yyyyMMdd') filed_date",
        "to_utc_timestamp(cast(accepted as timestamp), 'America/New_York') accepted_at",
    ).withColumn("source_quarter", F.lit(manifest["quarter"])).withColumn(
        "archive_sha256", F.lit(manifest["archive_sha256"]),
    )
    numeric = read("num.txt").selectExpr(
        "adsh accession", "tag", "version taxonomy", "to_date(ddate, 'yyyyMMdd') period_end",
        "cast(qtrs as int) quarters", "uom unit", "cast(value as decimal(38, 8)) amount",
    )
    facts = numeric.join(submissions, "accession", "inner").select(*FIELDS).dropDuplicates()
    return submissions, facts


def latest_rows(facts):
    from pyspark.sql import Window, functions as F

    order = Window.partitionBy(*KEY).orderBy(F.desc("accepted_at"), F.desc("accession"))
    return facts.withColumn("version_rank", F.row_number().over(order)).where("version_rank = 1").drop("version_rank")


def match_keys(keys):
    return " AND ".join(f"target.{key} = incoming.{key}" for key in keys)


def merge(spark, table, frame, keys, update=False):
    frame.createOrReplaceTempView("merge_source")
    update_sql = "WHEN MATCHED THEN UPDATE SET *" if update else ""
    spark.sql(f"""
        MERGE INTO {table} target USING merge_source incoming ON {match_keys(keys)}
        {update_sql}
        WHEN NOT MATCHED THEN INSERT *
    """)


class InterruptedAfterStage(RuntimeError):
    """Intentional interruption after a selected table commit in a local experiment."""


def interrupt_if_requested(stage, interrupt_after):
    if stage == interrupt_after:
        raise InterruptedAfterStage(f"Interrupted after the {stage} table commit")


def snapshot_id(spark, table):
    refs = spark.table(f"{table}.refs").where("name = 'main'").select("snapshot_id").take(1)
    return refs[0].snapshot_id if refs else None


def published_tables(spark):
    batches = spark.table(BATCHES)
    publication = batches.where("publish_version IS NOT NULL").orderBy(
        batches.publish_version.desc(),
    ).select(*PUBLICATION_COLUMNS).take(1)
    if not publication:
        # Legacy ledgers record completed quarters but no snapshot IDs.
        facts = spark.table(FACT).join(
            batches.selectExpr("quarter AS source_quarter"), "source_quarter", "left_semi",
        )
        return facts, latest_rows(facts), dict.fromkeys(PUBLICATION_COLUMNS)

    info = publication[0].asDict()

    def read_snapshot(table, snapshot):
        if snapshot is None:
            return spark.table(table).limit(0)
        return spark.read.option("snapshot-id", str(snapshot)).table(table)

    return read_snapshot(FACT, info["fact_snapshot_id"]), read_snapshot(LATEST, info["latest_snapshot_id"]), info


def ingest(spark, batch, interrupt_after=None):
    from pyspark.sql import functions as F

    manifest = json.loads((batch / "manifest.json").read_text())
    quarter = manifest["quarter"]
    digest = manifest["archive_sha256"]
    batches = spark.table(BATCHES)
    existing = batches.where(F.col("quarter") == quarter).collect()
    if existing:
        if any(row.archive_sha256 != digest for row in existing):
            raise ValueError(f"SEC archive changed for {quarter}. Rebuild a separate warehouse to preserve both editions.")
        return {"quarter": quarter, "status": "already_ingested"}

    pending = spark.table(FACT).select("source_quarter").distinct().where(
        F.col("source_quarter") != quarter,
    ).join(batches.selectExpr("quarter AS source_quarter"), "source_quarter", "left_anti").take(1)
    if pending:
        raise ValueError(f"Retry the incomplete quarter {pending[0].source_quarter} before ingesting {quarter}")
    version = (batches.agg(F.max("publish_version")).first()[0] or 0) + 1
    started = time.monotonic()
    submissions, facts = read_batch(spark, batch, manifest)
    facts.persist()
    try:
        bad = facts.where(
            "cik IS NULL OR accepted_at IS NULL OR period_end IS NULL OR "
            "quarters IS NULL OR amount IS NULL OR accession IS NULL"
        ).limit(1).collect()
        if bad:
            raise ValueError(f"Incomplete SEC fact: {bad[0]}")
        duplicates = facts.groupBy(*RAW_KEY).count().where("count > 1").limit(1).collect()
        if duplicates:
            raise ValueError(f"Conflicting facts share an accession and business key: {duplicates[0]}")
        common = facts.alias("incoming").join(spark.table(FACT).alias("target"), RAW_KEY)
        if common.where(F.col("incoming.amount") != F.col("target.amount")).limit(1).count():
            raise ValueError("An existing SEC accession and fact key carries a different amount")

        merge(spark, "sec.financial.submissions", submissions, ["accession"])
        merge(spark, FACT, facts, RAW_KEY)
        interrupt_if_requested("facts", interrupt_after)
        affected_keys = facts.select(*KEY).distinct().persist()
        try:
            candidates = spark.table(FACT).join(F.broadcast(affected_keys), KEY, "inner")
            merge(spark, LATEST, latest_rows(candidates), KEY, update=True)
            interrupt_if_requested("latest", interrupt_after)
            count = facts.count()
            keys = affected_keys.count()
            fact_snapshot = snapshot_id(spark, FACT)
            latest_snapshot = snapshot_id(spark, LATEST)
            spark.createDataFrame(
                [(quarter, digest, manifest["url"], count, keys, version, fact_snapshot, latest_snapshot)],
                "quarter string, archive_sha256 string, source_url string, accepted_facts long, updated_keys long, "
                "publish_version long, fact_snapshot_id long, latest_snapshot_id long",
            ).withColumn("completed_at", F.current_timestamp()).writeTo(BATCHES).append()
        finally:
            affected_keys.unpersist()
    finally:
        facts.unpersist()
    return {
        "quarter": quarter, "status": "ingested", "accepted_facts": count,
        "updated_keys": keys, "duration_seconds": round(time.monotonic() - started, 2),
    }


def as_of(spark, day, cik, tag):
    from pyspark.sql import functions as F

    cutoff = utc_cutoff(day)
    published_facts, _, _ = published_tables(spark)
    facts = published_facts.where(
        (F.col("accepted_at") < F.lit(cutoff)) & (F.col("cik") == cik) & (F.col("tag") == tag),
    )
    return latest_rows(facts).orderBy(F.desc("period_end"), "quarters")


def compare(spark):
    from pyspark.sql import functions as F

    expected = latest_rows(spark.table(FACT)).select(*FIELDS)
    actual = spark.table(LATEST).select(*FIELDS)
    missing = expected.exceptAll(actual).count()
    extra = actual.exceptAll(expected).count()
    revisions = (
        spark.table(FACT).groupBy(*KEY).agg(
            F.countDistinct("amount").alias("distinct_values"),
            F.min("accepted_at").alias("first_accepted_utc"),
            F.max("accepted_at").alias("last_accepted_utc"),
        ).where("distinct_values > 1")
    )
    # Prioritize a pair with an actual change across two disclosure dates.
    examples = revisions.where("to_date(first_accepted_utc) <> to_date(last_accepted_utc)").orderBy(
        F.desc("distinct_values"), "cik", "tag", F.desc("period_end"),
    ).limit(4).collect()
    return {
        "missing_from_incremental": missing, "extra_in_incremental": extra,
        "fact_count": spark.table(FACT).count(),
        "duplicate_fact_keys": spark.table(FACT).groupBy(*RAW_KEY).count().where("count > 1").count(),
        "completed_quarters": [row.quarter for row in spark.table(BATCHES).select("quarter").orderBy("quarter").collect()], "latest_count": actual.count(),
        "examples": [row.asDict() for row in examples],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("run/sec"))
    parser.add_argument("--jar", type=Path, default=Path(".runtime/iceberg.jar"))
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--metastore-uri")
    commands = parser.add_subparsers(dest="command", required=True)
    load = commands.add_parser("ingest")
    load.add_argument("batches", type=Path, nargs="+")
    failpoint = load.add_mutually_exclusive_group()
    failpoint.add_argument("--interrupt-after", choices=("facts", "latest"),
                           help="Local experiment only: exit after a table commit but before publication")
    failpoint.add_argument("--interrupt-after-facts", dest="interrupt_after", action="store_const", const="facts",
                           help="Compatibility alias for --interrupt-after facts")
    failpoint.add_argument("--interrupt-after-latest", dest="interrupt_after", action="store_const", const="latest",
                           help="Compatibility alias for --interrupt-after latest")
    query = commands.add_parser("as-of")
    query.add_argument("--date", required=True)
    query.add_argument("--cik", type=int, required=True)
    query.add_argument("--tag", required=True)
    query.add_argument("--limit", type=int, default=12)
    commands.add_parser("verify")
    commands.add_parser("published", help="Inspect the reader-visible fact and latest snapshots")
    args = parser.parse_args()
    if not args.jar.is_file():
        parser.error(f"Iceberg runtime missing: {args.jar}. Run scripts/bootstrap.sh.")
    if getattr(args, "interrupt_after", None) and (args.metastore_uri or len(args.batches) != 1):
        parser.error("The interruption experiment requires one batch and a local catalog")
    with warehouse_lock(args.root):
        spark = spark_session(args.root, args.jar, args.master, args.metastore_uri)
        try:
            initialize(spark)
            if args.command == "ingest":
                for batch in args.batches:
                    try:
                        report = ingest(spark, batch, args.interrupt_after)
                    except InterruptedAfterStage as failure:
                        print(str(failure), file=sys.stderr, flush=True)
                        raise SystemExit(75) from None
                    print(json.dumps(report, ensure_ascii=False), flush=True)
            elif args.command == "as-of":
                print(json.dumps(
                    [row.asDict() for row in as_of(spark, args.date, args.cik, args.tag).limit(args.limit).collect()],
                    default=str, ensure_ascii=False, indent=2,
                ))
            elif args.command == "published":
                facts, latest, publication = published_tables(spark)
                print(json.dumps({
                    **publication, "fact_count": facts.count(), "latest_count": latest.count(),
                    "completed_quarters": [r.quarter for r in spark.table(BATCHES).select("quarter").orderBy("quarter").collect()],
                }, indent=2))
            else:
                report = compare(spark)
                print(json.dumps(report, default=str, ensure_ascii=False, indent=2))
                if any(report[key] for key in ("missing_from_incremental", "extra_in_incremental", "duplicate_fact_keys")):
                    raise SystemExit(1)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
