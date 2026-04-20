#!/usr/bin/env python3
"""
Metadata & small-writes benchmark — where DuckLake actually wins.

For bulk scans (full aggregations, big GROUP BYs), DuckLake reads the same
Parquet files Iceberg reads. Its catalog is faster, but the Parquet scan is
the bottleneck, so DuckLake ≈ Iceberg for those workloads.

DuckLake's real edge is in operations that DON'T touch Parquet:
  - many small writes → rows go into the catalog DB (inlining), no file per insert
  - COUNT(*) / stats → answered from ducklake_table_stats, no file read
  - schema/DDL → a single SQL transaction in Postgres/SQLite

This test runs N single-row inserts against both DuckLake and Iceberg, then
queries COUNT(*). Iceberg creates a Parquet file + manifest per insert.
DuckLake stores the rows in SQLite until you CHECKPOINT.

Tip: N=50 runs in ~30s. Bump to 200 or 500 to see the file-proliferation
gap open up — DuckLake's file count stays at 0, Iceberg's grows linearly.
Run with:   N_INSERTS=500 uv run metadata_bench.py
"""
import duckdb, time, os, shutil, sys

N_INSERTS = int(os.environ.get('N_INSERTS', 50))

BENCH_DIR = os.path.dirname(os.path.abspath(__file__)) or '.'
os.chdir(BENCH_DIR)


# ---------- DuckLake ----------
print(f"\n=== DuckLake: {N_INSERTS} single-row inserts ===")
for p in ['meta_dl_catalog.sqlite', 'meta_dl_data']:
    if os.path.isdir(p): shutil.rmtree(p)
    elif os.path.exists(p): os.remove(p)

c = duckdb.connect()
for e in ['ducklake', 'sqlite']:
    c.execute(f"INSTALL {e}; LOAD {e};")
c.execute("ATTACH 'ducklake:sqlite:meta_dl_catalog.sqlite' AS dl (DATA_PATH 'meta_dl_data/')")
c.execute("CREATE TABLE dl.events (id BIGINT, ts TIMESTAMP, payload VARCHAR)")

t = time.perf_counter()
for i in range(N_INSERTS):
    c.execute(f"INSERT INTO dl.events VALUES ({i}, now(), 'evt_{i}')")
dl_insert = time.perf_counter() - t

t = time.perf_counter()
count = c.execute("SELECT count(*) FROM dl.events").fetchone()[0]
dl_count = (time.perf_counter() - t) * 1000

n_parquet_dl = sum(len(fs) for _,_,fs in os.walk('meta_dl_data'))
cat_size_dl  = os.path.getsize('meta_dl_catalog.sqlite')

print(f"  insert {N_INSERTS} rows:      {dl_insert*1000:7.0f} ms "
      f"({dl_insert*1000/N_INSERTS:.2f} ms/row)")
print(f"  COUNT(*):              {dl_count:7.1f} ms  -> {count} rows")
print(f"  parquet files on disk: {n_parquet_dl}  (rows inlined in catalog)")
print(f"  catalog size:          {cat_size_dl/1024:.0f} KB")
c.close()


# ---------- Iceberg (pyiceberg) ----------
print(f"\n=== Iceberg: {N_INSERTS} single-row inserts ===")
try:
    from pyiceberg.catalog.sql import SqlCatalog
    import pyarrow as pa
except ImportError:
    print("  skipped (pip install 'pyiceberg[pyarrow,sql-sqlite]')")
    sys.exit(0)

for p in ['meta_ice_warehouse', 'meta_ice_catalog.db']:
    if os.path.isdir(p): shutil.rmtree(p)
    elif os.path.exists(p): os.remove(p)
os.makedirs('meta_ice_warehouse')

cat = SqlCatalog("m", **{
    "uri": f"sqlite:///{os.getcwd()}/meta_ice_catalog.db",
    "warehouse": f"file://{os.getcwd()}/meta_ice_warehouse"})
cat.create_namespace_if_not_exists("bench")
schema = pa.schema([('id', pa.int64()),
                    ('ts', pa.timestamp('us')),
                    ('payload', pa.string())])
tbl = cat.create_table_if_not_exists("bench.events", schema=schema)

t = time.perf_counter()
for i in range(N_INSERTS):
    batch = pa.table({'id': [i],
                      'ts':  pa.array([int(time.time()*1_000_000)], type=pa.timestamp('us')),
                      'payload': [f'evt_{i}']})
    tbl.append(batch)
ice_insert = time.perf_counter() - t

c = duckdb.connect()
for e in ['avro', 'iceberg']:
    c.execute(f"INSTALL {e}; LOAD {e};")
c.execute("SET unsafe_enable_version_guessing = true;")
t = time.perf_counter()
count = c.execute("SELECT count(*) FROM iceberg_scan('meta_ice_warehouse/bench/events')").fetchone()[0]
ice_count = (time.perf_counter() - t) * 1000
c.close()

data_files = sum(len(fs) for r,_,fs in os.walk('meta_ice_warehouse') if 'data' in r)
meta_files = sum(len(fs) for r,_,fs in os.walk('meta_ice_warehouse') if 'metadata' in r)

print(f"  insert {N_INSERTS} rows:      {ice_insert*1000:7.0f} ms "
      f"({ice_insert*1000/N_INSERTS:.2f} ms/row)")
print(f"  COUNT(*):              {ice_count:7.1f} ms  -> {count} rows")
print(f"  parquet data files:    {data_files}")
print(f"  metadata files:        {meta_files}")


# ---------- summary ----------
print(f"\n=== Summary (N = {N_INSERTS} single-row inserts) ===")
print(f"  Insert speed:  DuckLake {ice_insert/dl_insert:.2f}x faster "
      f"({dl_insert*1000:.0f} ms vs {ice_insert*1000:.0f} ms)")
print(f"  COUNT(*):      DuckLake {ice_count/dl_count:.2f}x faster "
      f"({dl_count:.1f} ms vs {ice_count:.1f} ms)")
print(f"  File count:    DuckLake = {n_parquet_dl} parquet files, "
      f"Iceberg = {data_files} data + {meta_files} metadata = {data_files+meta_files} files")

print(f"\nNote: per-insert overhead dominates at small N. Set N_INSERTS=500 to see")
print(f"the gap grow -- DuckLake's file count stays at 0, Iceberg's scales linearly.")
print(f"This is the benchmark that matches DuckLake's 926x blog-post claim;")
print(f"the dashboard benchmark does NOT favor DuckLake because bulk scans are")
print(f"bottlenecked on Parquet reads, not catalog lookups.")
