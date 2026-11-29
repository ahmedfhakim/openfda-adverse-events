# openFDA Adverse Events Pipeline

A batch data pipeline that ingests FDA drug adverse event reports from the [openFDA API](https://open.fda.gov/apis/drug/event/) into a partitioned Parquet data lake. It's containerized with Docker, scheduled and backfilled with Airflow, and modeled further with PySpark.

## Architecture

```mermaid
flowchart LR
    API[openFDA API] -->|paginated, retries with backoff| RAW[landing/<br/>raw JSON pages]
    RAW --> T[flatten + type<br/>+ data quality checks]
    T -->|checks pass| LAKE[(lake/reports<br/>Parquet, partitioned<br/>by receive_date)]
    T -->|checks fail| STOP[run fails,<br/>nothing written]
    RAW --> JSONL[landing_jsonl/<br/>pruned JSON Lines]
    JSONL --> SPARK[PySpark:<br/>dedup + explode]
    SPARK --> CHILD[(lake/drugs<br/>lake/reactions)]
    AF[Airflow DAG<br/>daily schedule + backfills] -. runs .-> DOCKER[Docker image] -.-> T
```

## What it does

- **Ingests** one day at a time from a paginated REST API, with retries and exponential backoff for temporary errors (429, 5xx) and immediate failure for permanent ones (403, 400).
- **Lands raw data** as-is in `landing/`, so any day can be reprocessed without calling the API again.
- **Flattens and types** nested JSON into a fixed schema (integers, dates, booleans) enforced with PyArrow.
- **Checks data quality before writing:** no empty loads, no null IDs, no duplicate report versions, every row's date matches its partition. A failing check stops the run, so bad data never reaches the lake.
- **Writes Hive-style partitions** (`receive_date=YYYY-MM-DD`), overwriting a partition on rerun, so loads are **idempotent** and backfills are safe.
- **Loads incrementally** from a high-water mark derived from the lake itself (the latest partition that contains rows).
- **Models child tables in PySpark:** one row per drug and per reaction, keeping the latest version of each report with a window function, joined to a lookup table with a broadcast join.

## Quick start

```bash
# 1. Configure (get a free key at open.fda.gov)
echo "OPENFDA_API_KEY=your_key" > .env
pip install -r requirements.txt

# 2. Load a date range, or continue from the latest loaded day
python ingest.py --start 2025-01-01 --end 2025-01-07
python ingest.py --incremental --end 2025-01-17

# 3. Run the tests
python -m pytest -v
```

### With Docker
```bash
docker build -t openfda-ingest .
docker run --rm --user "$(id -u):$(id -g)" -e OPENFDA_API_KEY \
  -v "$PWD/lake:/app/lake" -v "$PWD/landing:/app/landing" \
  openfda-ingest --start 2025-01-08
```

### With Airflow
`dags/openfda_daily.py` runs the Docker image once per day with retries. To backfill:
```bash
airflow backfill create --dag-id openfda_daily_ingest --from-date 2025-01-10 --to-date 2025-01-15
```

## Project structure

| Path | Purpose |
|---|---|
| `ingest.py` | Ingestion CLI: fetch, flatten, quality checks, partitioned Parquet, incremental mode |
| `dags/openfda_daily.py` | Airflow DAG: daily schedule, retries, backfills |
| `Dockerfile` | Container image with pinned dependencies |
| `spark_explore.py` | PySpark: dedup, drugs and reactions tables, broadcast join, query plan |
| `to_jsonl.py` | Converts raw API pages to pruned JSON Lines for Spark |
| `explore_formats.py` | Benchmarks CSV vs Parquet, columnar storage and partition pruning |
| `tests/` | Unit tests for flattening and data quality checks |

## Design decisions

- **Partition overwrite instead of append:** reruns and backfills replace a day instead of duplicating it.
- **Quality checks before the write, not after:** a failed check exits non-zero, so Airflow marks the task failed and alerts.
- **High-water mark from the data, not a state file:** deleting a partition makes the next incremental run reload it automatically.
- **JSON Lines for Spark:** each raw API page is one large JSON document, which ran Spark out of memory. Converting to one report per line and keeping only needed fields fixed it.
- **Explicit schema:** types are declared up front so bad values fail loudly instead of silently becoming strings.

## Results from a January 2025 sample

| Measurement | Result |
|---|---|
| Raw JSON → pruned JSON Lines | 1.2 GB → 33 MB |
| CSV vs Parquet, ~2M rows | 87.1 MB vs 2.3 MB; query 0.622 s vs 0.017 s |
| Partition pruning, one-day query | 1 of 7 files scanned |
| Reports, Jan 1–15 2025 | 47,614 (weekday ~4,000–5,500; weekends ~500–600) |

Most-reported suspect drugs in the sample: Dupixent, acetaminophen, fentanyl, prednisone and Mounjaro. These are report counts, not risk: FAERS reflects how often drugs are used and reported, not how dangerous they are.

## Known limitations and next steps

- openFDA publishes with a lag of several months, so a daily schedule for the current date finds no data. Production would schedule with an offset, or wait for the source with a sensor.
- Drug names aren't yet normalized (brand vs generic); `generic_name` from the openFDA enrichment is kept for this.
- Next: CI with GitHub Actions, an AWS version (S3, Athena, Terraform), and Iceberg tables to support MERGE for report versions.
