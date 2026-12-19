"""Compare promo_performance now with an earlier version of it, row by row.

Used after a one-month run on unchanged data (Drill 3): the rebuilt promotions must
come out exactly as the full run built them, so both differences must be 0.

Run inside the container from ~/work/jobs, with a snapshot id from table_history.py:
    spark-submit compare_promo.py <snapshot_id>
Reads only; writes nothing.
"""

import argparse

import settings


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare promo_performance with one of its snapshots.")
    parser.add_argument("snapshot_id", type=int, help="the snapshot to compare with, from table_history.py")
    args = parser.parse_args()

    spark = settings.get_spark("compare_promo")
    table = settings.PROMO_PERFORMANCE_TABLE
    now = spark.table(table)
    before = spark.sql(f"SELECT * FROM {table} VERSION AS OF {args.snapshot_id}")
    print(f"rows now: {now.count()}, rows in snapshot {args.snapshot_id}: {before.count()}")
    print(f"rows now that differ from the snapshot: {now.exceptAll(before).count()}")
    print(f"rows in the snapshot that are gone or changed now: {before.exceptAll(now).count()}")
    spark.stop()


if __name__ == "__main__":
    main()
