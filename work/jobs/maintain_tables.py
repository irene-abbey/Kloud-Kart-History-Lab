"""Keep the curated tables fast to read and their history bounded, without changing any number.

For every curated table:
- rewrite_data_files: combines small files into larger ones. The clickstream arrives as
  thousands of small files (data_findings.md, finding 13), and every one-month rerun and
  run log row adds more; fewer, larger files are faster to read.
- expire_snapshots: forgets table versions older than SNAPSHOT_RETENTION_DAYS, always keeping
  the last SNAPSHOTS_TO_KEEP. Recent versions stay readable, so the before and after of the
  corrections (the MERGE) can still be compared within that time.
- rewrite_manifests: tidies the small index files Iceberg uses to find data files.
None of these change the rows in a table; they change how the rows are stored. It runs last,
after the report is built, so a maintenance problem can never hold up the numbers. A
one-month run skips it; the next full run tidies the files that month added.
"""

import argparse
from datetime import UTC, datetime, timedelta

import settings

TABLES = [
    settings.PRODUCTS_TABLE,
    settings.PROMOTIONS_TABLE,
    settings.ORDER_LINES_TABLE,
    settings.EVENTS_TABLE,
    settings.REJECTED_ROWS_TABLE,
    settings.PROMO_PERFORMANCE_TABLE,
    settings.APPLIED_CORRECTIONS_TABLE,
    settings.RUN_LOG_TABLE,
]
SNAPSHOT_RETENTION_DAYS = 30
# Only files below this size are combined. Files of several MB already read quickly, and
# merging them would rewrite millions of rows every run for little gain (tuning step 1,
# docs/runtime_report.md, where this cost 36 s on 1,197 event files).
SMALL_FILE_BYTES = 4 * 1024 * 1024
SNAPSHOTS_TO_KEEP = 10

CATALOG = settings.NAMESPACE.split(".")[0]


def data_files(spark, table: str) -> int:
    """How many data files the table's current version uses."""
    return spark.sql(f"SELECT COUNT(*) AS n FROM {table}.files").first()["n"]


def row_count(spark, table: str) -> int:
    """How many rows the table's current version holds."""
    return spark.table(table).count()


def run(spark, dataset: str) -> dict:
    """Compact, expire and tidy every curated table. Returns the counts for the run log."""
    settings.source_path(dataset)  # stops early on an unknown dataset
    expire_before = (datetime.now(UTC) - timedelta(days=SNAPSHOT_RETENTION_DAYS)).strftime("%Y-%m-%d %H:%M:%S")
    counts = {"files_before": 0, "files_after": 0, "snapshots_expired": 0}

    for table in TABLES:
        rows_before, files_before = row_count(spark, table), data_files(spark, table)

        spark.sql(
            f"CALL {CATALOG}.system.rewrite_data_files(table => '{table}', "
            f"options => map('min-file-size-bytes', '{SMALL_FILE_BYTES}'))"
        )
        expired = spark.sql(
            f"CALL {CATALOG}.system.expire_snapshots(table => '{table}', "
            f"older_than => TIMESTAMP '{expire_before}', retain_last => {SNAPSHOTS_TO_KEEP})"
        ).first()
        spark.sql(f"CALL {CATALOG}.system.rewrite_manifests(table => '{table}')")

        rows_after, files_after = row_count(spark, table), data_files(spark, table)
        if rows_after != rows_before:
            raise ValueError(f"{table} had {rows_before} rows before maintenance and {rows_after} after. Stopped.")

        counts["files_before"] += files_before
        counts["files_after"] += files_after
        counts["snapshots_expired"] += expired["deleted_manifest_lists_count"]
        print(f"{table}: {files_before} data files before, {files_after} after, rows unchanged ({rows_after})")
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Compact and tidy the curated Iceberg tables.")
    parser.add_argument("--dataset", choices=settings.DATASETS, default="history")
    args = parser.parse_args()

    spark = settings.get_spark("maintain_tables")
    print("maintain_tables finished:", run(spark, args.dataset))
    spark.stop()
