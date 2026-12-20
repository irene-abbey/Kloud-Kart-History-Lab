"""Show what Finance's corrections changed, from order_lines' own history (time travel).

The corrections are applied by one MERGE, which makes its own snapshot of order_lines.
This finds the newest snapshot that changed the corrected lines (the MERGE of the last
full run, or of a run that reloaded those lines) and compares it with the snapshot just
before it, for the lines the corrections touched. It prints, per promotion: the lines
corrected, the discount before and after, and the delivered revenue net of discount
before and after. This is what an auditor asks for, and what the memo reports. Reads
only; writes nothing.

Run inside the container from ~/work/jobs:
    spark-submit corrections_before_after.py
    spark-submit corrections_before_after.py --merge-snapshot <snapshot_id>   # an older MERGE
"""

import argparse

import schemas
import settings
from pyspark.sql import functions as F

KEYS = schemas.ORDER_LINE_KEYS


def candidate_snapshots(spark, limit: int = 12) -> list:
    """(snapshot, parent) pairs on the current branch of order_lines, newest first, that
    changed rows. Maintenance only rewrites files (operation replace), so it is skipped."""
    table = settings.ORDER_LINES_TABLE
    rows = spark.sql(
        f"SELECT s.snapshot_id, s.parent_id FROM {table}.history h JOIN {table}.snapshots s "
        "ON h.snapshot_id = s.snapshot_id "
        f"WHERE h.is_current_ancestor AND s.operation <> 'replace' ORDER BY h.made_current_at DESC LIMIT {limit}"
    ).collect()
    return [(row["snapshot_id"], row["parent_id"]) for row in rows if row["parent_id"] is not None]


def parent_of(spark, snapshot_id: int) -> int:
    """The snapshot a given snapshot was made from."""
    table = settings.ORDER_LINES_TABLE
    return spark.sql(f"SELECT parent_id FROM {table}.snapshots WHERE snapshot_id = {snapshot_id}").first()["parent_id"]


def main() -> None:
    parser = argparse.ArgumentParser(description="Before and after Finance's corrections, by promotion.")
    parser.add_argument(
        "--merge-snapshot", type=int, help="the MERGE snapshot to compare; found from the table history if left out"
    )
    args = parser.parse_args()

    with settings.spark_session("corrections_before_after") as spark:
        table = settings.ORDER_LINES_TABLE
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
                F.sum(F.when(delivered, line_value - F.col("discount_ghs")).otherwise(0)).alias(
                    f"net_delivered_{label}"
                ),
            )

        def compare(after_id: int, before_id: int):
            result = version(before_id, "before").join(version(after_id, "after").drop("lines"), "promo_code")
            totals = result.agg(*[F.sum(c).alias(c) for c in result.columns if c != "promo_code"]).first()
            return result.orderBy("promo_code"), totals

        def is_the_merge(totals) -> bool:
            # The MERGE leaves every corrected line correct and found some that were not.
            return totals["lines_correct_after"] == totals["lines"] > totals["lines_correct_before"]

        # A one-month run reloads one month and repeats the MERGE, which then changes only that
        # month's corrected lines, so the newest MERGE is not always the one that made the whole
        # change. The MERGE whose parent had the fewest corrected lines is: normally the last
        # full run's, whose parent held none.
        pairs = [(args.merge_snapshot, parent_of(spark, args.merge_snapshot))] if args.merge_snapshot else None
        best = None
        for after_id, before_id in pairs or candidate_snapshots(spark):
            result, totals = compare(after_id, before_id)
            if is_the_merge(totals) and (
                best is None or totals["lines_correct_before"] < best[3]["lines_correct_before"]
            ):
                best = (after_id, before_id, result, totals)
                if totals["lines_correct_before"] == 0:
                    break
        if best is None:
            raise ValueError(
                "No recent snapshot of order_lines changed the corrected lines' discounts. "
                "Pass --merge-snapshot with a snapshot id from table_history.py."
            )
        after_id, before_id, result, totals = best

        print(f"order_lines before the corrections: snapshot {before_id}; after: snapshot {after_id}")
        result.show(truncate=False)
        print(
            f"All corrected lines: {totals['lines']}; discount {totals['discount_before']} -> "
            f"{totals['discount_after']} GHS; delivered revenue net of discount {totals['net_delivered_before']} -> "
            f"{totals['net_delivered_after']} GHS."
        )


if __name__ == "__main__":
    main()
