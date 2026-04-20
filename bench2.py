#!/usr/bin/env python3
"""
Hot vs cold benchmark: internal storage vs external table access.

The article's claim is that hot/frequently-queried data belongs internal
(loaded into the DB) and cold/archival data belongs external (sitting on
S3, accessed via external tables). This benchmark quantifies why.

Three scenarios:
  1. DASHBOARD  — 3 queries replayed 10x each (30 queries total).
                  Internal wins because repeat queries hit the buffer pool.
                  External pays IO/parse overhead on every single query.
  2. ARCHIVE    — one fresh query on a fresh connection. The single-shot
                  cost of external access. Shows external is fine for rare
                  queries — the latency is not catastrophic.
  3. STORAGE    — on-disk size of each format. Internal DB storage is
                  expensive per GB vs Parquet on S3; this is why cold
                  data goes external.

Usage:
    pip install 'duckdb>=1.5' 'pyiceberg[pyarrow,sql-sqlite]'
    python hot_cold.py setup       # generate TPC-H SF=1 in all formats
    python hot_cold.py dashboard   # the hot-workload benchmark
    python hot_cold.py archive     # the cold-workload benchmark
    python hot_cold.py storage     # file sizes + estimated cost
    python hot_cold.py all
    python hot_cold.py clean
"""
import duckdb, time, os, sys, shutil, gc, statistics

SF = 1
THREADS = 4
DASHBOARD_REPEATS = 10   # how many times the "dashboard" re-runs
BENCH_DIR = os.path.dirname(os.path.abspath(__file__)) or '.'
os.chdir(BENCH_DIR)

EXTS = ['tpch', 'iceberg', 'ducklake', 'sqlite', 'httpfs']

def con(path=':memory:'):
    c = duckdb.connect(path)
    for e in EXTS:
        c.execute(f"INSTALL {e}; LOAD {e};")
    c.execute("SET unsafe_enable_version_guessing = true;")
    c.execute(f"SET threads = {THREADS};")
    return c

def hdr(m): print(f"\n{'='*64}\n{m}\n{'='*64}")


# ---------- setup: generate TPC-H SF=1 in 4 formats ----------
def setup():
    hdr(f"Generating TPC-H SF={SF}")
    if os.path.exists('native.duckdb'): os.remove('native.duckdb')
    c = con('native.duckdb')
    c.execute(f"CALL dbgen(sf={SF})"); c.execute("CHECKPOINT"); c.close()
    print(f"  native.duckdb         {os.path.getsize('native.duckdb')/1e6:7.1f} MB")

    c = con()
    c.execute("ATTACH 'native.duckdb' AS src (READ_ONLY)")
    for opts, path in [("FORMAT parquet, COMPRESSION zstd", 'lineitem.parquet')]:
        if os.path.exists(path): os.remove(path)
        c.execute(f"COPY (SELECT * FROM src.lineitem) TO '{path}' ({opts})")
        print(f"  {path:20s}  {os.path.getsize(path)/1e6:7.1f} MB")
    c.close()

    for p in ['ducklake_data', 'ducklake_catalog.sqlite']:
        if os.path.isdir(p): shutil.rmtree(p)
        elif os.path.exists(p): os.remove(p)
    c = con()
    c.execute("ATTACH 'native.duckdb' AS src (READ_ONLY)")
    c.execute("ATTACH 'ducklake:sqlite:ducklake_catalog.sqlite' AS dl (DATA_PATH 'ducklake_data/')")
    c.execute("CREATE TABLE dl.lineitem AS SELECT * FROM src.lineitem")
    sz = sum(os.path.getsize(os.path.join(r,f)) for r,_,fs in os.walk('ducklake_data') for f in fs)
    print(f"  ducklake_data/        {sz/1e6:7.1f} MB")
    c.close()

    try:
        from pyiceberg.catalog.sql import SqlCatalog
    except ImportError:
        print("  iceberg: skipped (pip install 'pyiceberg[pyarrow,sql-sqlite]')")
        return
    for p in ['iceberg_warehouse', 'iceberg_catalog.db']:
        if os.path.isdir(p): shutil.rmtree(p)
        elif os.path.exists(p): os.remove(p)
    os.makedirs('iceberg_warehouse')
    cat = SqlCatalog("local", **{
        "uri": f"sqlite:///{os.getcwd()}/iceberg_catalog.db",
        "warehouse": f"file://{os.getcwd()}/iceberg_warehouse"})
    cat.create_namespace_if_not_exists("bench")
    c = con('native.duckdb'); arrow_tbl = c.execute("SELECT * FROM lineitem").to_arrow_table(); c.close()
    cat.create_table_if_not_exists("bench.lineitem", schema=arrow_tbl.schema).append(arrow_tbl)
    sz = sum(os.path.getsize(os.path.join(r,f)) for r,_,fs in os.walk('iceberg_warehouse') for f in fs)
    print(f"  iceberg_warehouse/    {sz/1e6:7.1f} MB")


# ---------- backend definitions ----------
BACKENDS = [
    # (label, tier, setup_sql_to_create_view_`li`)
    ("Internal (DuckDB)", "hot",  "CREATE OR REPLACE VIEW li AS SELECT * FROM native.lineitem"),
    ("External Parquet",  "cold", "CREATE OR REPLACE VIEW li AS SELECT * FROM read_parquet('lineitem.parquet')"),
    ("External Iceberg",  "cold", "CREATE OR REPLACE VIEW li AS SELECT * FROM iceberg_scan('iceberg_warehouse/bench/lineitem')"),
    ("DuckLake",          "cold", "CREATE OR REPLACE VIEW li AS SELECT * FROM dl.lineitem"),
]

def attach(c):
    c.execute("ATTACH 'native.duckdb' AS native (READ_ONLY)")
    c.execute("ATTACH 'ducklake:sqlite:ducklake_catalog.sqlite' AS dl "
              "(DATA_PATH 'ducklake_data/', READ_ONLY)")

# A small dashboard of 3 queries.
DASHBOARD = {
    'q_agg':   """SELECT l_returnflag, sum(l_quantity), avg(l_discount), count(*)
                    FROM li WHERE l_shipdate <= DATE '1998-09-02'
                    GROUP BY l_returnflag""",
    'q_range': """SELECT l_shipmode, sum(l_extendedprice) rev
                    FROM li WHERE l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1995-03-31'
                    GROUP BY l_shipmode""",
    'q_top':   """SELECT l_partkey, sum(l_extendedprice) rev
                    FROM li GROUP BY l_partkey ORDER BY rev DESC LIMIT 10""",
}


# ---------- scenario 1: dashboard (hot path) ----------
def dashboard():
    hdr(f"DASHBOARD — 3 queries × {DASHBOARD_REPEATS} repeats = "
        f"{3 * DASHBOARD_REPEATS} total queries per backend")
    print("Shows the cost of NOT loading data internally: external pays IO/parse")
    print("on every repeat, internal serves from the buffer pool.\n")

    rows = []
    for label, tier, setup_sql in BACKENDS:
        gc.collect()
        c = con(); attach(c); c.execute(setup_sql)

        # Prime each query once — makes "steady-state dashboard" the thing
        # we measure, not connection / extension warmup.
        for q in DASHBOARD.values(): c.execute(q).fetchall()

        per_query_times = {}
        total_start = time.perf_counter()
        for _ in range(DASHBOARD_REPEATS):
            for qname, qsql in DASHBOARD.items():
                t = time.perf_counter()
                c.execute(qsql).fetchall()
                per_query_times.setdefault(qname, []).append((time.perf_counter()-t)*1000)
        total = time.perf_counter() - total_start

        p50 = statistics.median([t for ts in per_query_times.values() for t in ts])
        p95 = sorted([t for ts in per_query_times.values() for t in ts])[int(0.95*3*DASHBOARD_REPEATS)]
        rows.append((label, tier, total*1000, p50, p95))
        print(f"  {label:20s}  total {total*1000:8.0f} ms   "
              f"p50 {p50:6.1f} ms   p95 {p95:6.1f} ms")
        c.close()

    print("\n### Dashboard workload (lower is better)\n")
    print("| Backend | Tier | Total time (30 queries) | Median query | p95 | vs internal |")
    print("|---|---|---|---|---|---|")
    baseline = rows[0][2]
    for label, tier, total, p50, p95 in rows:
        print(f"| {label} | {tier} | {total:,.0f} ms | {p50:.1f} ms | {p95:.1f} ms | "
              f"{total/baseline:.1f}× |")


# ---------- scenario 2: archive (cold path) ----------
def archive():
    hdr("ARCHIVE — one fresh query, never run again (cold data pattern)")
    print("Shows external is viable for rare queries. No repeat, no cache benefit.\n")

    # To isolate first-touch cost we start a FRESH process per backend via
    # subprocess. This is the most honest way to measure cold-start.
    import subprocess
    for label, _tier, setup_sql in BACKENDS:
        script = f"""
import duckdb, time
c = duckdb.connect()
for e in {EXTS!r}: c.execute(f'INSTALL {{e}}; LOAD {{e}};')
c.execute("SET unsafe_enable_version_guessing = true;")
c.execute("SET threads = {THREADS};")
c.execute("ATTACH 'native.duckdb' AS native (READ_ONLY)")
c.execute("ATTACH 'ducklake:sqlite:ducklake_catalog.sqlite' AS dl "
          "(DATA_PATH 'ducklake_data/', READ_ONLY)")
c.execute({setup_sql!r})
t = time.perf_counter()
c.execute({next(iter(DASHBOARD.values()))!r}).fetchall()
print(f'{{(time.perf_counter()-t)*1000:.1f}}')
"""
        t = time.perf_counter()
        out = subprocess.run([sys.executable, '-c', script],
                             capture_output=True, text=True, timeout=60)
        wall = (time.perf_counter() - t) * 1000
        query_ms = float(out.stdout.strip()) if out.stdout.strip() else float('nan')
        print(f"  {label:20s}  process-startup+query {wall:7.0f} ms   "
              f"query-only {query_ms:7.1f} ms")


# ---------- scenario 3: storage ----------
def storage():
    hdr("STORAGE — on-disk size (why cold data goes external)")
    items = [
        ('native.duckdb (internal, full DB)', 'native.duckdb'),
        ('lineitem.parquet (raw external)',   'lineitem.parquet'),
        ('ducklake_data/ + catalog',          ['ducklake_data', 'ducklake_catalog.sqlite']),
        ('iceberg_warehouse/',                'iceberg_warehouse'),
    ]
    def sz(p):
        if isinstance(p, list):  return sum(sz(x) for x in p)
        if not os.path.exists(p): return 0
        if os.path.isfile(p):    return os.path.getsize(p)
        return sum(os.path.getsize(os.path.join(r,f)) for r,_,fs in os.walk(p) for f in fs)
    print(f"{'Format':40s} {'MB':>8s}   est. monthly cost at 1 TB")
    print('-' * 90)
    # very rough reference prices 2025/2026 list
    prices = {
        'native.duckdb (internal, full DB)': ("~$23/TB on Snowflake capacity, ~$40/TB on-demand"),
        'lineitem.parquet (raw external)':   ("~$23/TB S3 Standard, ~$12.50/TB S3 IA, ~$1/TB Glacier Deep"),
        'ducklake_data/ + catalog':          ("~$23/TB S3 + catalog DB (a few $ for Postgres)"),
        'iceberg_warehouse/':                ("~$23/TB S3 + catalog service (Glue/Polaris free-to-cheap)"),
    }
    for label, p in items:
        print(f"{label:40s} {sz(p)/1e6:8.1f}   {prices.get(label,'')}")
    print("\nOrder-of-magnitude: keeping 10 TB of archive data on S3 IA/Glacier is")
    print("$125 or $10 per month. The same 10 TB internal in Snowflake is ~$230/month.")


# ---------- clean ----------
def clean():
    for p in ['native.duckdb', 'lineitem.parquet',
              'ducklake_data', 'ducklake_catalog.sqlite',
              'iceberg_warehouse', 'iceberg_catalog.db']:
        if os.path.isdir(p): shutil.rmtree(p)
        elif os.path.exists(p): os.remove(p)
    print("Cleaned.")


# ---------- main ----------
if __name__ == '__main__':
    cmd = sys.argv[1] if len(sys.argv) > 1 else 'all'
    {'setup': setup, 'dashboard': dashboard, 'archive': archive,
     'storage': storage, 'clean': clean,
     'all': lambda: (setup(), dashboard(), archive(), storage())}[cmd]()
