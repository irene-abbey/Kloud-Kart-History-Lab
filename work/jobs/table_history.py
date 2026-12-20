"""Show a curated table's versions (snapshots), newest first, and how its data is laid out now.

For each snapshot: when it was made, what it did, the rows and data files it added and
removed, and the row count after it. Then the table's columns, its partitioning now,
and its data files by the partitioning they were written with. Used to see what state a
table was left in after a failed or stopped run, to choose a snapshot to roll back to
(runbooks/recovery.md, sections 7 and 10), and to show that a layout change rewrote
nothing (ADR-003).

    spark-submit table_history.py order_lines
"""

import argparse

import settings
import tables


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("table", choices=sorted(settings.CURATED_TABLES), help="the table, for example order_lines")
    args = parser.parse_args()
    with settings.spark_session("table_history") as spark:
        table = settings.CURATED_TABLES[args.table]
        spark.sql(f"""
            SELECT h.made_current_at, h.snapshot_id, s.operation,
                   s.summary['added-records'] AS added, s.summary['deleted-records'] AS deleted,
                   s.summary['added-data-files'] AS files_added, s.summary['deleted-data-files'] AS files_removed,
                   s.summary['total-records'] AS total
            FROM {table}.history h JOIN {table}.snapshots s USING (snapshot_id)
            ORDER BY h.made_current_at DESC
        """).show(50, truncate=False)
        print(f"Columns: {', '.join(spark.table(table).columns)}")
        print(f"Partitioned now by: {', '.join(tables.partition_fields(spark, table)) or 'nothing'}")
        print("Data files of the current version, by the partitioning they were written with (spec_id):")
        spark.sql(f"""
            SELECT spec_id, COUNT(*) AS data_files, ROUND(SUM(file_size_in_bytes) / 1e6, 1) AS mb,
                   SUM(record_count) AS rows
            FROM {table}.files GROUP BY spec_id ORDER BY spec_id
        """).show(truncate=False)


if __name__ == "__main__":
    main()
