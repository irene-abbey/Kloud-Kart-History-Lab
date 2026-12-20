"""The single-machine alternative, actually run: DuckDB in the analyst's 2 GB, 2-CPU container.

ADR-005 asks whether this job needs Spark at all. DuckDB reads Parquet in pieces and
spills to disk, so unlike Pandas its memory does not grow with the data. Two jobs are
timed, each at today's volume and at three times it (the history read three times
over, with ids made unique per copy, because the generator stops at --scale 2):

- report: Adwoa's promotion report from the raw exports, with the fixes her script
  lacks (both platforms' event names, repeated events once, latest export of each order
  line, delivered revenue only). Finance's corrections and the reseller rule are left
  out, so its figures are close to, not equal to, promo_performance.
- rebuild-events: clean all events and write them as Parquet, the heaviest part of the
  curated rebuild (load_events). There is no Iceberg table, MERGE or history here.

Run from PowerShell (DuckDB is installed into the throwaway container only):
    docker compose --profile baseline run --rm --entrypoint bash pandas -c
      "pip install --quiet -r /home/jovyan/work/experiments/requirements.txt
       && python /home/jovyan/work/experiments/duckdb_alternative.py"
Results are added to /home/jovyan/work/duckdb_results.md, as one block stamped with the run
time; docs/ is not mounted in the container, so the file is then moved to docs/evidence/.
Reads the raw exports only. Before reading, it applies the pipeline's own schema contract
(schemas.py) to every raw file and to promotions.csv, and stops on any difference. The
results in docs/evidence/duckdb_results.md were measured before this check was added; they read the same files
the pipeline had just checked.
Memory: ru_maxrss is the process's highest use so far, and the jobs run one after another
in one process, so each reported figure is the highest up to that job, not its own peak.
"""

import argparse
import glob
import os
import resource
import shutil
import sys
import time

import duckdb
import evidence

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))

import schemas

SCRATCH = "/tmp/kk_duckdb"


def files(data: str, folder: str, marker: str) -> list:
    """Parquet files under data/folder whose path contains marker."""
    return sorted(f for f in glob.glob(f"{data}/{folder}/**/*.parquet", recursive=True) if marker in f)


def check_contract(data: str) -> None:
    """Check every raw file DuckDB will read against the pipeline's schema contract, or stop."""
    events = files(data, "clickstream", "/year=") + files(data, "clickstream", "/ingest_date=")
    schemas.group_files_by_version(events, {**schemas.OLD_EVENT_VERSIONS, **schemas.NEW_EVENT_VERSIONS})
    schemas.group_files_by_version(files(data, "orders", "/export_date="), schemas.ORDER_VERSIONS)
    schemas.check_csv_header(f"{data}/reference/promotions.csv", schemas.PROMOTION_COLUMNS)


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET memory_limit = '1GB'")  # leaves room in the 2 GB container for Python and file metadata
    con.execute("SET threads = 2")
    con.execute(f"SET temp_directory = '{SCRATCH}/spill'")
    con.execute("SET TimeZone = 'UTC'")
    con.execute("SET preserve_insertion_order = false")
    return con


def create_sources(con, data: str, copies: int) -> None:
    """Views of the raw exports, repeated `copies` times with ids made unique per copy."""
    con.read_parquet(files(data, "clickstream", "/year="), union_by_name=True).create_view("old_raw")
    con.read_parquet(files(data, "clickstream", "/ingest_date="), union_by_name=True).create_view("new_raw")
    con.read_parquet(files(data, "orders", "/export_date="), union_by_name=True).create_view("orders_raw")
    copy_list = ", ".join(str(n) for n in range(copies))
    con.execute(f"CREATE TEMP TABLE copies AS SELECT unnest([{copy_list}]) AS copy_no")
    con.execute("""
        CREATE VIEW old_events AS
        SELECT event_id || '#' || copy_no AS event_id, session_id, customer_id, product_id,
               CASE event_type WHEN 'page_view' THEN 'view' WHEN 'cart_add' THEN 'add_to_cart'
                               ELSE event_type END AS event_type,
               CAST(event_ts AS TIMESTAMP) AS event_ts, round(price_ghs, 2) AS price_ghs,
               device, city, referrer, order_id, NULL::VARCHAR AS app_version
        FROM old_raw, copies""")
    con.execute("""
        CREATE VIEW new_events AS
        SELECT event_id || '#' || copy_no AS event_id, any_value(session_id) AS session_id,
               any_value(NULLIF(customer_id, 0)) AS customer_id, any_value(product_id) AS product_id,
               any_value(event_type) AS event_type, any_value(CAST(event_ts AS TIMESTAMP)) AS event_ts,
               any_value(price_pesewas / 100.0) AS price_ghs, any_value(device) AS device, any_value(city) AS city,
               any_value(referrer) AS referrer, any_value(order_id) AS order_id,
               any_value(app_version) AS app_version
        FROM new_raw, copies
        GROUP BY event_id, copy_no""")  # re-sent copies of an event are identical (finding 3): keep one
    con.execute("""
        CREATE VIEW events AS
        SELECT * FROM (SELECT * FROM old_events UNION ALL SELECT * FROM new_events)
        WHERE event_ts >= TIMESTAMP '2024-10-01' AND event_ts < TIMESTAMP '2026-10-01'""")
    con.execute("""
        CREATE VIEW order_lines AS
        SELECT order_id || '#' || copy_no AS order_id, line_no, product_id, quantity, unit_price_ghs,
               discount_ghs, status, CAST(order_ts AS TIMESTAMP) AS order_ts
        FROM orders_raw, copies
        QUALIFY row_number() OVER (PARTITION BY order_id, line_no, copy_no ORDER BY exported_at DESC) = 1""")
    con.execute(f"""
        CREATE VIEW products AS SELECT product_id, category FROM read_parquet('{data}/reference/products.parquet')""")
    con.execute(f"""
        CREATE VIEW promotions AS
        SELECT promo_code, category, strptime(starts_at_local, '%Y-%m-%d %H:%M') AS starts_at,
               strptime(ends_at_local, '%Y-%m-%d %H:%M') AS ends_at
        FROM read_csv('{data}/reference/promotions.csv', header = true, all_varchar = true)""")


REPORT = """
WITH ev AS (
    SELECT p.promo_code,
           count(*) FILTER (WHERE e.event_type = 'view') AS views,
           count(*) FILTER (WHERE e.event_type = 'add_to_cart') AS cart_adds,
           count(*) FILTER (WHERE e.event_type = 'purchase') AS purchases
    FROM events e JOIN promotions p ON e.event_ts >= p.starts_at AND e.event_ts < p.ends_at
    LEFT JOIN products pr ON pr.product_id = e.product_id
    WHERE p.category = 'ALL' OR pr.category = p.category
    GROUP BY p.promo_code),
od AS (
    SELECT p.promo_code,
           count(DISTINCT o.order_id) FILTER (WHERE o.status IN ('delivered', 'pending')) AS orders,
           sum(o.quantity * o.unit_price_ghs - o.discount_ghs) FILTER (WHERE o.status = 'delivered') AS revenue_ghs
    FROM order_lines o JOIN promotions p ON o.order_ts >= p.starts_at AND o.order_ts < p.ends_at
    JOIN products pr ON pr.product_id = o.product_id
    WHERE p.category = 'ALL' OR pr.category = p.category
    GROUP BY p.promo_code)
SELECT p.promo_code, ev.views, ev.cart_adds, ev.purchases, od.orders, od.revenue_ghs
FROM promotions p LEFT JOIN ev USING (promo_code) LEFT JOIN od USING (promo_code)
"""


def run_report(con) -> str:
    rows = con.execute(f"SELECT count(*), sum(views), sum(orders), round(sum(revenue_ghs)) FROM ({REPORT})").fetchone()
    return f"{rows[0]} promotions, {rows[1]:,} views, {rows[2]:,} orders, GHS {rows[3]:,.0f} delivered revenue"


def run_rebuild_events(con) -> str:
    out = f"{SCRATCH}/events"
    con.execute(f"""
        COPY (SELECT *, strftime(event_ts, '%Y-%m') AS month FROM events)
        TO '{out}' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (month), OVERWRITE_OR_IGNORE)""")
    written = [os.path.join(d, n) for d, _, names in os.walk(out) for n in names]
    rows = con.execute(f"SELECT count(*) FROM read_parquet('{out}/**/*.parquet')").fetchone()[0]
    size = sum(os.path.getsize(f) for f in written) / 1e6
    return f"{rows:,} events written in {len(written)} files, {size:,.0f} MB"


JOBS = {"report": run_report, "rebuild-events": run_rebuild_events}


def main() -> None:
    parser = argparse.ArgumentParser(description="DuckDB on the analyst's laptop, at 1x and 3x volume.")
    parser.add_argument("--data", default="/home/jovyan/data/history")
    parser.add_argument("--out", default="/home/jovyan/work/duckdb_results.md")
    parser.add_argument("--jobs", nargs="+", choices=list(JOBS), default=list(JOBS))
    parser.add_argument("--copies", nargs="+", type=int, default=[1, 3], help="volume multiples to run")
    args = parser.parse_args()
    check_contract(args.data)
    lines = [f"### DuckDB {duckdb.__version__}, 2 CPUs, 2 GB container, memory limit 1 GB"]
    for job in args.jobs:
        for copies in args.copies:
            print(f"starting {job} at {copies}x volume", flush=True)
            shutil.rmtree(SCRATCH, ignore_errors=True)
            os.makedirs(f"{SCRATCH}/spill")
            con = connect()
            create_sources(con, args.data, copies)
            started = time.perf_counter()
            try:
                result = JOBS[job](con)
            except duckdb.Error as error:
                result = f"failed: {type(error).__name__}: {str(error).splitlines()[0]}"
            seconds = time.perf_counter() - started
            peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1e6  # kilobytes to GB, highest so far
            lines.append(f"- {job}, {copies}x volume: {seconds:,.0f} s, peak memory so far {peak:.2f} GB; {result}")
            print(lines[-1], flush=True)
            con.close()
    shutil.rmtree(SCRATCH, ignore_errors=True)
    evidence.add_block(args.out, lines)


if __name__ == "__main__":
    main()
