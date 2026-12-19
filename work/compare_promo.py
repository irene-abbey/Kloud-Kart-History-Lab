"""Compare promo_performance now with an earlier version of it, row by row.

Used after a one-month run on unchanged data: the rebuilt promotions must come out
exactly as the full run built them, so both counts must be 0.

Run inside the container from ~/work/jobs:
    spark-submit ../compare_promo.py <snapshot_id>
Reads only; writes nothing.
"""

import sys

sys.path.insert(0, "/home/jovyan/work/jobs")

import settings

snapshot_id = int(sys.argv[1])
spark = settings.get_spark("compare_promo")
table = settings.PROMO_PERFORMANCE_TABLE
now = spark.table(table)
before = spark.sql(f"SELECT * FROM {table} VERSION AS OF {snapshot_id}")

print(f"rows now: {now.count()}, rows in snapshot {snapshot_id}: {before.count()}")
print(f"rows now that differ from the snapshot: {now.exceptAll(before).count()}")
print(f"rows in the snapshot that are gone or changed now: {before.exceptAll(now).count()}")
spark.stop()
