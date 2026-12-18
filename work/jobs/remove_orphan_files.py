"""List, and optionally delete, the data files a failed run left behind in a curated table.

When a job is stopped part way through a write, Spark may already have written some
Parquet files into the table's data folder, but the run never committed them: no
snapshot refers to them, so no reader ever sees them. They only take up space.
This script compares the files on disk with every file any snapshot still refers to,
and lists the difference. Nothing is deleted unless --delete is given.

Iceberg's own remove_orphan_files procedure refuses to touch files younger than 24
hours, to protect writes still in progress. This script is for the hour after a
failure, so it carries the same protection another way: --delete refuses to run while
the pipeline's run lock exists (settings.RUN_LOCK, runbooks/recovery.md, section 6).

Usage:
    spark-submit remove_orphan_files.py --table events
    spark-submit remove_orphan_files.py --table events --delete
"""

import argparse
import os

import settings

TABLES = {
    "order_lines": settings.ORDER_LINES_TABLE,
    "events": settings.EVENTS_TABLE,
    "rejected_rows": settings.REJECTED_ROWS_TABLE,
    "promo_performance": settings.PROMO_PERFORMANCE_TABLE,
    "applied_corrections": settings.APPLIED_CORRECTIONS_TABLE,
    "products": settings.PRODUCTS_TABLE,
    "promotions": settings.PROMOTIONS_TABLE,
    "run_log": settings.RUN_LOG_TABLE,
}


def local_path(path: str) -> str:
    """Turn a file URI such as file:/home/... or file:///home/... into a plain path."""
    for prefix in ("file://", "file:"):
        if path.startswith(prefix):
            return path[len(prefix) :]
    return path


def find_orphans(spark, table: str) -> list:
    """Data files under the table's folder that no snapshot refers to."""
    location = local_path(
        spark.sql(f"DESCRIBE TABLE EXTENDED {table}").filter("col_name = 'Location'").first()["data_type"]
    )
    referenced = {
        local_path(row["file_path"]) for row in spark.sql(f"SELECT file_path FROM {table}.all_files").collect()
    }
    on_disk = [
        os.path.join(folder, name)
        for folder, _, names in os.walk(os.path.join(location, "data"))
        for name in names
        if name.endswith(".parquet")
    ]
    return sorted(path for path in on_disk if path not in referenced)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="List or delete files a failed run left in a curated table.")
    parser.add_argument("--table", choices=sorted(TABLES), required=True)
    parser.add_argument(
        "--delete", action="store_true", help="Delete the files listed. Only when no run is in progress."
    )
    args = parser.parse_args()

    if args.delete:
        settings.refuse_if_run_in_progress()
    spark = settings.get_spark("remove_orphan_files")
    table = TABLES[args.table]
    orphans = find_orphans(spark, table)
    size_mb = sum(os.path.getsize(path) for path in orphans) / 1_000_000
    print(f"{table}: {len(orphans)} files ({size_mb:.1f} MB) that no snapshot refers to.")
    for path in orphans:
        print("  ", path)
    if args.delete:
        for path in orphans:
            os.remove(path)
        print(f"Deleted {len(orphans)} files. The table's rows are unchanged: no snapshot used them.")
    elif orphans:
        print("Nothing deleted. Rerun with --delete once you are sure no pipeline run is in progress.")
    spark.stop()
