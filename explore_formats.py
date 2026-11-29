import time
from pathlib import Path

import duckdb

LAKE = "read_parquet('lake/reports/*/*.parquet', hive_partitioning = true)"
Path("compare").mkdir(exist_ok=True)
con = duckdb.connect()


def size_mb(path: str) -> float:
    p = Path(path)
    files = [p] if p.is_file() else [f for f in p.rglob("*") if f.is_file()]
    return sum(f.stat().st_size for f in files) / 1_000_000


def timed(label: str, sql: str) -> None:
    start = time.perf_counter()
    con.sql(sql).fetchall()
    print(f"  {label:<10} {time.perf_counter() - start:.3f}s")


# Build a ~2M-row table: 100 copies of the week
con.sql(f"CREATE TABLE big AS SELECT r.*, g.copy_id FROM {LAKE} r, range(100) g(copy_id)")
rows = con.sql("SELECT COUNT(*) FROM big").fetchall()[0][0]
print(f"Test table: {rows:,} rows\n")
con.sql("COPY big TO 'compare/big.csv' (HEADER)")
con.sql("COPY big TO 'compare/big.parquet' (FORMAT parquet)")

print("1. STORAGE SIZE")
print(f"  Raw JSON, 1 week (landing/):  {size_mb('landing'):8.1f} MB")
print(f"  Parquet, 1 week (lake/):      {size_mb('lake'):8.1f} MB")
print(f"  CSV, 2M rows:                 {size_mb('compare/big.csv'):8.1f} MB")
print(f"  Parquet, 2M rows:             {size_mb('compare/big.parquet'):8.1f} MB")

print("\n2. QUERY SPEED: average age by country, 2M rows")
query = "SELECT country, AVG(patient_age) FROM {src} GROUP BY 1"
timed("CSV", query.format(src="read_csv('compare/big.csv')"))
timed("Parquet", query.format(src="read_parquet('compare/big.parquet')"))

print("\n3. COLUMNAR STORAGE: size of each column inside big.parquet")
con.sql("""
    SELECT path_in_schema AS column_name,
           ROUND(SUM(total_compressed_size) / 1e6, 2) AS mb
    FROM parquet_metadata('compare/big.parquet')
    GROUP BY 1 ORDER BY 2 DESC
""").show()

print("4. PARTITION PRUNING: query plan for a single day")
plan = con.sql(
    f"EXPLAIN ANALYZE SELECT COUNT(*) FROM {LAKE} WHERE receive_date = DATE '2025-01-04'"
).fetchall()[0][1]
print(plan)
