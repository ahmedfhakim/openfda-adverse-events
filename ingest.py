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

# NEW: logging setup (timestamp, level, message)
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
    # CHANGED: clear this day's old raw files first, so reruns never leave stale pages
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
    # CHANGED: delete-then-write, so a rerun replaces the partition exactly
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True)
    out_path = out_dir / "data.parquet"

    table = pa.Table.from_pylist(rows, schema=SCHEMA)
    table = table.drop_columns(["receive_date"])
    pq.write_table(table, out_path)
    return out_path


# NEW: yields each date from start to end, inclusive
def date_range(start: date, end: date):
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


# NEW: one full day of the pipeline: fetch, flatten, write
def run_day(day: date) -> int:
    day_str = day.strftime("%Y%m%d")
    raw = fetch_day(day_str)
    rows = [flatten_report(r) for r in raw]
    path = write_parquet(rows, day_str)
    log.info("%s: wrote %s rows to %s", day.isoformat(), len(rows), path)
    return len(rows)


# NEW: command-line arguments
def parse_args():
    parser = argparse.ArgumentParser(description="Ingest openFDA drug adverse events into a Parquet lake.")
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="First day, YYYY-MM-DD")
    parser.add_argument("--end", type=date.fromisoformat, help="Last day, YYYY-MM-DD (defaults to --start)")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    end = args.end or args.start
    total = 0
    for day in date_range(args.start, end):
        total += run_day(day)
    log.info("Done: %s rows across %s to %s", total, args.start, end)