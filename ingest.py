import json, os, time, requests
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

load_dotenv()
BASE_URL = "https://api.fda.gov/drug/event.json"
RETRYABLE_STATUSES = {429, 500, 502, 503, 504}
EMPTY_RESPONSE = {"meta": {"results": {"total": 0}}, "results": []}

# NEW: the exact columns and types every Parquet file will have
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
            print(f"Network error, retrying in {2 ** attempt}s (attempt {attempt})")
            time.sleep(2 ** attempt)
            continue

        # openFDA returns 404 when a day has no reports: treat as empty, not an error
        if resp.status_code == 404:
            return EMPTY_RESPONSE

        # temporary problems (rate limit, server errors): wait and retry
        if resp.status_code in RETRYABLE_STATUSES and attempt < max_retries:
            print(f"Got {resp.status_code}, retrying in {2 ** attempt}s (attempt {attempt})")
            time.sleep(2 ** attempt)
            continue

        # permanent problems (403 bad key, 400 bad query): fail immediately
        resp.raise_for_status()
        return resp.json()


def fetch_day(day: str) -> list:
    all_results = []
    skip = 0
    limit = 1000
    while True:
        data = fetch_page(day, skip=skip, limit=limit)
        with open(f"landing/{day}_page{skip // limit}.json", "w") as f:
            json.dump(data, f)
        all_results.extend(data["results"])
        total = data["meta"]["results"]["total"]
        if len(all_results) >= total:
            break
        skip += limit
    return all_results


# NEW: safe converters that return None instead of crashing on bad values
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


# CHANGED: now returns real types, and keeps the age unit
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


# NEW: write one day's rows to a Hive-style partition folder
def write_parquet(rows: list, day: str) -> Path:
    partition = f"receive_date={day[:4]}-{day[4:6]}-{day[6:]}"
    out_dir = Path("lake/reports") / partition
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "data.parquet"

    table = pa.Table.from_pylist(rows, schema=SCHEMA)
    # the date lives in the folder name, so drop it from the file (Spark/Hive convention)
    table = table.drop_columns(["receive_date"])
    pq.write_table(table, out_path)
    return out_path


# CHANGED: fetch, flatten, write
if __name__ == "__main__":
    day = "20250101"
    raw = fetch_day(day)
    rows = [flatten_report(r) for r in raw]
    path = write_parquet(rows, day)
    print(f"Wrote {len(rows)} rows to {path}")