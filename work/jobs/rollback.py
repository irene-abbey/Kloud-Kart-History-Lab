"""Roll a curated table back to one of its earlier versions (snapshots).

Only when no run is in progress, and only after checking what that snapshot holds
(runbooks/recovery.md, section 10). Afterwards, rerun the pipeline from the stage
after the one that wrote this table.

    spark-submit rollback.py order_lines <snapshot_id>
"""

import argparse

import settings


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("table", help="table name without the namespace, for example order_lines")
    parser.add_argument("snapshot_id", type=int, help="the snapshot to return to, from table_history.py")
    args = parser.parse_args()
    settings.refuse_if_run_in_progress()
    spark = settings.get_spark("rollback")
    table = f"{settings.NAMESPACE}.{args.table}"
    catalog = settings.NAMESPACE.split(".")[0]
    spark.sql(f"CALL {catalog}.system.rollback_to_snapshot('{table}', {args.snapshot_id})").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
