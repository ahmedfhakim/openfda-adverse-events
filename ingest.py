import argparse, json, logging, os, shutil, time, requests
from datetime import date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

load_dotenv()
BASE_URL = "https://api.fda.gov/drug/event.json"
RETRYABLE_STATUSES = {429, 500, 502, 503, 504}
EMPTY_RESPONSE = {"meta": {"results": {"total": 0}}, "results": []}
LANDING_DIR = Path("landing")
LAKE_DIR = Path("lake/reports")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("ingest")

SCHEMA = pa.schema([
    ("safety_report_id", pa.string()),
    ("report_version", pa.int32()),
    ("receive_date", pa.date32()),
    ("serious", pa.bool_()),
    ("country", pa.string()),
    ("patient_sex", pa.string()),
    ("patient_age", pa.int32()),
    ("patient_age_unit", pa.string()),
    ("num_drugs", pa.int32()),
    ("num_reactions", pa.int32()),
])


def fetch_page(day: str, skip: int = 0, limit: int = 100, max_retries: int = 3) -> dict:
    params = {
        "search": f"receivedate:[{day} TO {day}]",
        "limit": limit,
        "skip": skip,
        "api_key": os.getenv("OPENFDA_API_KEY", "").strip(),
    }
    for attempt in range(1, max_retries + 1):
        try:
            resp = requests.get(BASE_URL, params=params, timeout=30)
        except (requests.ConnectionError, requests.Timeout):
            if attempt == max_retries:
                raise
            log.warning("Network error, retrying in %ss (attempt %s)", 2 ** attempt, attempt)
            time.sleep(2 ** attempt)
            continue

        if resp.status_code == 404:
            return EMPTY_RESPONSE

        if resp.status_code in RETRYABLE_STATUSES and attempt < max_retries:
            log.warning("Got %s, retrying in %ss (attempt %s)", resp.status_code, 2 ** attempt, attempt)
            time.sleep(2 ** attempt)
            continue

        resp.raise_for_status()
        return resp.json()


def fetch_day(day: str) -> list:
    LANDING_DIR.mkdir(exist_ok=True)
    for old_file in LANDING_DIR.glob(f"{day}_page*.json"):
        old_file.unlink()

    all_results = []
    skip = 0
    limit = 1000
    while True:
        data = fetch_page(day, skip=skip, limit=limit)
        with open(LANDING_DIR / f"{day}_page{skip // limit}.json", "w") as f:
            json.dump(data, f)
        all_results.extend(data["results"])
        total = data["meta"]["results"]["total"]
        if len(all_results) >= total:
            break
        skip += limit
    return all_results


def to_int(value):
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def to_date(value):
    try:
        return datetime.strptime(value, "%Y%m%d").date()
    except (TypeError, ValueError):
        return None


def flatten_report(record: dict) -> dict:
    """Turn one nested openFDA report into a flat, typed row."""
    patient = record.get("patient", {})
    return {
        "safety_report_id": record.get("safetyreportid"),
        "report_version": to_int(record.get("safetyreportversion")),
        "receive_date": to_date(record.get("receivedate")),
        "serious": {"1": True, "2": False}.get(record.get("serious")),
        "country": record.get("occurcountry"),
        "patient_sex": patient.get("patientsex"),
        "patient_age": to_int(patient.get("patientonsetage")),
        "patient_age_unit": patient.get("patientonsetageunit"),
        "num_drugs": len(patient.get("drug", [])),
        "num_reactions": len(patient.get("reaction", [])),
    }


def write_parquet(rows: list, day: str) -> Path:
    partition = f"receive_date={day[:4]}-{day[4:6]}-{day[6:]}"
    out_dir = LAKE_DIR / partition
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True)
    out_path = out_dir / "data.parquet"

    table = pa.Table.from_pylist(rows, schema=SCHEMA)
    table = table.drop_columns(["receive_date"])
    pq.write_table(table, out_path)
    return out_path


# NEW: data quality checks that stop the run BEFORE anything is written
class DataQualityError(Exception):
    pass


def check_quality(rows: list, day: date) -> None:
    def fail(message):
        raise DataQualityError(f"{day.isoformat()}: {message}")

    if not rows:
        fail("0 rows returned (the source may not have published this day yet)")

    ids = [r["safety_report_id"] for r in rows]
    if any(i is None for i in ids):
        fail("found rows with a null safety_report_id")

    keys = [(r["safety_report_id"], r["report_version"]) for r in rows]
    duplicates = len(keys) - len(set(keys))
    if duplicates:
        fail(f"{duplicates} duplicate (report id, version) rows")

    wrong_day = sum(r["receive_date"] != day for r in rows)
    if wrong_day:
        fail(f"{wrong_day} rows have a receive_date other than {day}")

    null_serious_rate = sum(r["serious"] is None for r in rows) / len(rows)
    if null_serious_rate > 0.05:
        fail(f"'serious' is null in {null_serious_rate:.1%} of rows (limit 5%)")


# NEW: high-water mark = the latest partition that actually contains rows
def latest_loaded_day():
    days = []
    for partition in LAKE_DIR.glob("receive_date=*"):
        data_file = partition / "data.parquet"
        if data_file.exists() and pq.ParquetFile(data_file).metadata.num_rows > 0:
            days.append(date.fromisoformat(partition.name.split("=", 1)[1]))
    return max(days, default=None)


def date_range(start: date, end: date):
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


# CHANGED: check quality between flatten and write
def run_day(day: date) -> int:
    day_str = day.strftime("%Y%m%d")
    raw = fetch_day(day_str)
    rows = [flatten_report(r) for r in raw]
    check_quality(rows, day)
    path = write_parquet(rows, day_str)
    log.info("%s: wrote %s rows to %s", day.isoformat(), len(rows), path)
    return len(rows)


# CHANGED: either --start, or --incremental to pick up where the lake left off
def parse_args():
    parser = argparse.ArgumentParser(description="Ingest openFDA drug adverse events into a Parquet lake.")
    parser.add_argument("--start", type=date.fromisoformat, help="First day, YYYY-MM-DD")
    parser.add_argument("--end", type=date.fromisoformat, help="Last day, YYYY-MM-DD (defaults to the first day)")
    parser.add_argument("--incremental", action="store_true",
                        help="Start the day after the latest loaded partition")
    args = parser.parse_args()
    if args.incremental == bool(args.start):
        parser.error("use exactly one of --start or --incremental")
    return args


if __name__ == "__main__":
    args = parse_args()

    if args.incremental:
        latest = latest_loaded_day()
        if latest is None:
            log.error("No loaded partitions found; run once with --start first")
            raise SystemExit(1)
        start = latest + timedelta(days=1)
        log.info("High-water mark: %s, starting from %s", latest, start)
    else:
        start = args.start
    end = args.end or start

    if start > end:
        log.info("Up to date: nothing to load through %s", end)
        raise SystemExit(0)

    total = 0
    for day in date_range(start, end):
        total += run_day(day)
    log.info("Done: %s rows across %s to %s", total, start, end)