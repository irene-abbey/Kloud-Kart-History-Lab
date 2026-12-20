"""Compare promo_performance now with an earlier version of it, row by row.

Used after a one-month run on unchanged data (Drill 3): the rebuilt promotions must
come out exactly as the full run built them, so both differences must be 0.
Exits with code 1 if either difference is not 0, so a script can check it.

Run inside the container from ~/work/jobs, with a snapshot id from table_history.py:
    spark-submit compare_promo.py <snapshot_id>
Reads only; writes nothing.
"""

import argparse
import sys

import settings


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare promo_performance with one of its snapshots.")
    parser.add_argument("snapshot_id", type=int, help="the snapshot to compare with, from table_history.py")
    args = parser.parse_args()

    with settings.spark_session("compare_promo") as spark:
        table = settings.PROMO_PERFORMANCE_TABLE
        now = spark.table(table)
        before = spark.sql(f"SELECT * FROM {table} VERSION AS OF {args.snapshot_id}")
        print(f"rows now: {now.count()}, rows in snapshot {args.snapshot_id}: {before.count()}")
        differ_now = now.exceptAll(before).count()
        gone_or_changed = before.exceptAll(now).count()
    print(f"rows now that differ from the snapshot: {differ_now}")
    print(f"rows in the snapshot that are gone or changed now: {gone_or_changed}")
    if differ_now or gone_or_changed:
        print("DIFFERENT: the table does not match the snapshot.")
        sys.exit(1)
    print("SAME: the table matches the snapshot row for row.")


if __name__ == "__main__":
    main()
