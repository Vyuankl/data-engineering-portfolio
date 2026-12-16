"""Download and stage SEC as-filed financial statements."""
import argparse
import csv
import hashlib
import io
import json
import re
import shutil
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo
from zipfile import ZipFile

BASE = "https://www.sec.gov/files/dera/data/financial-statement-data-sets"
TAGS = {
    "Assets", "NetIncomeLoss", "Revenues", "SalesRevenueNet",
    "RevenueFromContractWithCustomerExcludingAssessedTax", "OperatingIncomeLoss",
}
FORMS = {"10-K", "10-Q", "10-K/A", "10-Q/A"}
SUB_COLUMNS = ("adsh", "cik", "name", "form", "period", "filed", "accepted")
NUM_COLUMNS = ("adsh", "tag", "version", "ddate", "qtrs", "uom", "segments", "coreg", "value")


def quarter_url(quarter):
    if not re.fullmatch(r"20\d\dq[1-4]", quarter):
        raise ValueError("Quarter must use YYYYqN, for example 2025q1")
    return f"{BASE}/{quarter}.zip"


def utc_cutoff(day):
    """Return the UTC instant immediately after a calendar day in SEC local time."""
    next_day = date.fromisoformat(day) + timedelta(days=1)
    local_cutoff = datetime.combine(next_day, time.min).replace(tzinfo=ZoneInfo("America/New_York"))
    return local_cutoff.astimezone(timezone.utc)


def file_sha256(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def download(quarter, target, user_agent):
    url = quarter_url(quarter)
    if target.exists():
        with ZipFile(target):
            return
    if not user_agent or "@" not in user_agent:
        raise ValueError("Provide --user-agent with your name and email for the SEC")
    target.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=target.parent) as directory:
        pending = Path(directory) / target.name
        with urlopen(Request(url, headers={"User-Agent": user_agent}), timeout=60) as response:
            if response.status != 200:
                raise ValueError(f"Expected a complete archive, received HTTP {response.status}")
            with pending.open("wb") as output:
                shutil.copyfileobj(response, output)
        with ZipFile(pending):
            pending.replace(target)


def stage(quarter, archive, destination):
    url = quarter_url(quarter)
    digest = file_sha256(archive)
    final = destination / f"{quarter}-{digest[:16]}"
    if (final / "manifest.json").is_file():
        return final
    destination.mkdir(parents=True, exist_ok=True)

    with TemporaryDirectory(dir=destination) as directory:
        pending = Path(directory) / "batch"
        pending.mkdir()
        submissions = set()
        with ZipFile(archive) as source:
            def project(filename, fields, include):
                with source.open(filename) as member, (pending / filename).open("w", newline="") as output:
                    rows = csv.DictReader(io.TextIOWrapper(member, encoding="utf-8-sig"), delimiter="\t")
                    # Earlier SEC releases did not expose the segments column.
                    missing = set(fields) - set(rows.fieldnames or ()) - {"segments"}
                    if missing:
                        raise ValueError(f"{filename} missing fields {sorted(missing)}")
                    writer = csv.DictWriter(output, fieldnames=fields, delimiter="\t", extrasaction="ignore")
                    writer.writeheader()
                    count = 0
                    for row in rows:
                        if include(row):
                            writer.writerow(row)
                            count += 1
                    return count

            def keep_submission(row):
                if row["form"] in FORMS:
                    submissions.add(row["adsh"])
                    return True
                return False

            submission_count = project("sub.txt", SUB_COLUMNS, keep_submission)
            number_count = project(
                "num.txt", NUM_COLUMNS,
                lambda row: row["adsh"] in submissions and row["tag"] in TAGS
                and row["version"].startswith("us-gaap/") and row["uom"] == "USD"
                and not row.get("segments") and not row.get("coreg") and bool(row["value"]),
            )
        manifest = {
            "quarter": quarter, "archive_sha256": digest, "url": url,
            "submissions": submission_count, "observations": number_count,
            "tags": sorted(TAGS),
        }
        (pending / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        try:
            pending.rename(final)
        except OSError:
            if not (final / "manifest.json").is_file():
                raise
    return final


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("quarter")
    parser.add_argument("--archive", type=Path)
    parser.add_argument("--cache", type=Path, default=Path(".runtime"))
    parser.add_argument("--staging", type=Path, default=Path("run/sec/staging"))
    parser.add_argument("--user-agent")
    args = parser.parse_args()
    quarter_url(args.quarter)
    archive = args.archive or args.cache / f"{args.quarter}.zip"
    if args.archive is None:
        download(args.quarter, archive, args.user_agent)
    print(stage(args.quarter, archive, args.staging).resolve())


if __name__ == "__main__":
    main()
