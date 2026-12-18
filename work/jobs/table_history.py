"""List a curated table's versions (snapshots), newest first: when each was made, what it did, and its row count.

Used to see what state a table was left in after a failed or stopped run, and to
choose a snapshot to roll back to (runbooks/recovery.md, sections 7 and 10).

    spark-submit table_history.py order_lines
"""

import argparse

import settings


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("table", help="table name without the namespace, for example order_lines")
    args = parser.parse_args()
    spark = settings.get_spark("table_history")
    table = f"{settings.NAMESPACE}.{args.table}"
    spark.sql(f"""
        SELECT h.made_current_at, h.snapshot_id, s.operation,
               s.summary['added-records'] AS added, s.summary['deleted-records'] AS deleted,
               s.summary['total-records'] AS total
        FROM {table}.history h JOIN {table}.snapshots s USING (snapshot_id)
        ORDER BY h.made_current_at DESC
    """).show(50, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
