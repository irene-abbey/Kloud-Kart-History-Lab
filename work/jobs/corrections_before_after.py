"""Show what Finance's corrections changed, from order_lines' own history (time travel).

The corrections are applied by one MERGE, which makes its own snapshot of order_lines.
This compares the table at that snapshot with the snapshot just before it, for the lines
the corrections touched, and prints, per promotion: the lines corrected, the discount
before and after, and the delivered revenue net of discount before and after. This is
what an auditor asks for, and what the memo reports. Reads only; writes nothing.

Run inside the container from ~/work/jobs:
    spark-submit corrections_before_after.py
    spark-submit corrections_before_after.py --merge-snapshot <snapshot_id>   # an older MERGE
"""

import argparse

import schemas
import settings
from pyspark.sql import functions as F

KEYS = ["order_id", "line_no"]


def latest_merge_snapshot(spark) -> tuple[int, int]:
    """(MERGE snapshot, the snapshot before it) on the current branch of order_lines.

    Maintenance runs after the MERGE and only rewrites files (operation replace), so the
    newest current-ancestor snapshot that is not a replace is the corrections' MERGE.
    """
    table = settings.ORDER_LINES_TABLE
    row = spark.sql(
        f"SELECT s.snapshot_id, s.parent_id FROM {table}.history h JOIN {table}.snapshots s "
        "ON h.snapshot_id = s.snapshot_id "
        "WHERE h.is_current_ancestor AND s.operation <> 'replace' ORDER BY h.made_current_at DESC LIMIT 1"
    ).first()
    return row["snapshot_id"], row["parent_id"]


def parent_of(spark, snapshot_id: int) -> int:
    """The snapshot a given snapshot was made from."""
    table = settings.ORDER_LINES_TABLE
    return spark.sql(f"SELECT parent_id FROM {table}.snapshots WHERE snapshot_id = {snapshot_id}").first()["parent_id"]


def main() -> None:
    parser = argparse.ArgumentParser(description="Before and after Finance's corrections, by promotion.")
    parser.add_argument("--merge-snapshot", type=int, help="the MERGE snapshot to compare; default the latest")
    args = parser.parse_args()

    spark = settings.get_spark("corrections_before_after")
    table = settings.ORDER_LINES_TABLE
    if args.merge_snapshot:
        after_id, before_id = args.merge_snapshot, parent_of(spark, args.merge_snapshot)
    else:
        after_id, before_id = latest_merge_snapshot(spark)

    fixes = spark.table(settings.APPLIED_CORRECTIONS_TABLE).select(*KEYS, "correct_discount_ghs")
    line_value = F.col("quantity") * F.col("unit_price_ghs")
    delivered = F.col("status") == schemas.DELIVERED

    def version(snapshot_id: int, label: str):
        lines = spark.sql(f"SELECT * FROM {table} VERSION AS OF {snapshot_id}").join(fixes, KEYS)
        return lines.groupBy("promo_code").agg(
            F.count("*").alias("lines"),
            F.sum(F.when(F.col("discount_ghs") == F.col("correct_discount_ghs"), 1).otherwise(0)).alias(
                f"lines_correct_{label}"
            ),
            F.sum("discount_ghs").alias(f"discount_{label}"),
            F.sum(F.when(delivered, line_value - F.col("discount_ghs")).otherwise(0)).alias(f"net_delivered_{label}"),
        )

    before, after = version(before_id, "before"), version(after_id, "after")
    result = before.join(after.drop("lines"), "promo_code").orderBy("promo_code")
    totals = result.agg(*[F.sum(c).alias(c) for c in result.columns if c != "promo_code"]).first()
    if totals["lines_correct_after"] != totals["lines"] or totals["lines_correct_before"] >= totals["lines"]:
        raise ValueError(
            f"Snapshot {after_id} does not look like the corrections' MERGE on top of {before_id}: "
            f"{totals['lines_correct_before']} of {totals['lines']} lines already correct before, "
            f"{totals['lines_correct_after']} after. Pass --merge-snapshot from table_history.py."
        )

    print(f"order_lines before the corrections: snapshot {before_id}; after: snapshot {after_id}")
    result.show(truncate=False)
    print(
        f"All corrected lines: {totals['lines']}; discount {totals['discount_before']} -> {totals['discount_after']} "
        f"GHS; delivered revenue net of discount {totals['net_delivered_before']} -> "
        f"{totals['net_delivered_after']} GHS."
    )
    spark.stop()


if __name__ == "__main__":
    main()
