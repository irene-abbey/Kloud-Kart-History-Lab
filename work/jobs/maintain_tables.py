"""Keep the curated tables fast to read and their history bounded, without changing any number.

For every curated table:
- rewrite_data_files: combines small files into larger ones. The clickstream arrives as
  thousands of small files (data_findings.md, finding 13), and every one-month rerun and
  run log row adds more; fewer, larger files are faster to read.
- expire_snapshots: forgets table versions older than SNAPSHOT_RETENTION_DAYS, keeping the last
  SNAPSHOTS_TO_KEEP of each table's current line of versions. The four tables replaced whole by
  each run (products, promotions, applied_corrections, promo_performance) start a new line each
  time, so only their versions since the last run are kept; they are rebuilt, not rolled back.
  Recent versions stay readable, so the before and after of the corrections (the MERGE)
  can still be compared within that time.
- rewrite_manifests: tidies the small index files Iceberg uses to find data files.
None of these change the rows in a table; they change how the rows are stored. It runs last,
after the report is built, so a maintenance problem can never hold up the numbers. A
one-month run skips it; the next full run tidies the files that month added.
"""

import argparse
from datetime import UTC, datetime, timedelta

import settings

# The pipeline keeps 30 days of versions. Run on its own, --retention-days can shorten it,
# for example to show the effect of expiry on the dev copy (docs/runtime_report.md).
SNAPSHOT_RETENTION_DAYS = 30
# Only files below this size are combined. Files of several MB already read quickly, and
# merging them would rewrite millions of rows every run for little gain (tuning step 1,
# docs/runtime_report.md, where this cost 36 s on 1,197 event files).
SMALL_FILE_BYTES = 4 * 1024 * 1024
SNAPSHOTS_TO_KEEP = 10


def data_files(spark, table: str) -> int:
    """How many data files the table's current version uses."""
    return spark.sql(f"SELECT COUNT(*) AS n FROM {table}.files").first()["n"]


def snapshot_count(spark, table: str) -> int:
    """How many versions (snapshots) of the table are still kept."""
    return spark.sql(f"SELECT COUNT(*) AS n FROM {table}.snapshots").first()["n"]


def row_count(spark, table: str) -> int:
    """How many rows the table's current version holds."""
    return spark.table(table).count()


def run(spark, dataset: str, retention_days: int = SNAPSHOT_RETENTION_DAYS) -> dict:
    """Compact, expire and tidy every curated table. Returns the counts for the run log."""
    settings.source_path(dataset)  # stops early on an unknown dataset
    expire_before = (datetime.now(UTC) - timedelta(days=retention_days)).strftime("%Y-%m-%d %H:%M:%S")
    # manifest_lists_deleted is Iceberg's own count from expire_snapshots: one file per expired
    # snapshot that no remaining version still uses. snapshots_before and _after are the snapshots.
    counts = {
        "files_before": 0,
        "files_after": 0,
        "snapshots_before": 0,
        "snapshots_after": 0,
        "manifest_lists_deleted": 0,
    }

    for table in settings.CURATED_TABLES.values():
        rows_before, files_before = row_count(spark, table), data_files(spark, table)
        snapshots_before = snapshot_count(spark, table)

        spark.sql(
            f"CALL {settings.CATALOG}.system.rewrite_data_files(table => '{table}', "
            f"options => map('min-file-size-bytes', '{SMALL_FILE_BYTES}'))"
        )
        expired = spark.sql(
            f"CALL {settings.CATALOG}.system.expire_snapshots(table => '{table}', "
            f"older_than => TIMESTAMP '{expire_before}', retain_last => {SNAPSHOTS_TO_KEEP})"
        ).first()
        spark.sql(f"CALL {settings.CATALOG}.system.rewrite_manifests(table => '{table}')")

        rows_after, files_after = row_count(spark, table), data_files(spark, table)
        snapshots_after = snapshot_count(spark, table)
        if rows_after != rows_before:
            raise ValueError(f"{table} had {rows_before} rows before maintenance and {rows_after} after. Stopped.")

        counts["files_before"] += files_before
        counts["files_after"] += files_after
        counts["snapshots_before"] += snapshots_before
        counts["snapshots_after"] += snapshots_after
        counts["manifest_lists_deleted"] += expired["deleted_manifest_lists_count"]
        print(
            f"{table}: data files {files_before} -> {files_after}, snapshots {snapshots_before} -> "
            f"{snapshots_after}, manifest lists deleted {expired['deleted_manifest_lists_count']}, "
            f"data files deleted by expiry {expired['deleted_data_files_count']}, "
            f"rows unchanged ({rows_after})"
        )
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Compact and tidy the curated Iceberg tables.")
    parser.add_argument("--dataset", choices=settings.DATASETS, default="history")
    parser.add_argument(
        "--retention-days", type=int, default=SNAPSHOT_RETENTION_DAYS, help="keep versions this many days"
    )
    args = parser.parse_args()

    with (
        settings.holding_run_lock(f"maintain_tables on {args.dataset}"),
        settings.spark_session("maintain_tables") as spark,
    ):
        print("maintain_tables finished:", run(spark, args.dataset, args.retention_days))
