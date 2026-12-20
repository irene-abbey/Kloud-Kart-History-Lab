"""Apply Finance's discount corrections to the curated order_lines table.

Fixes from data_findings.md:
- finding 4: one flash sale's app orders recorded a 0.00 discount; Finance's promo
  corrections set the right discount with a MERGE. The values before the change stay
  readable through the table's history (Iceberg snapshots).
- finding 12: two corrections are listed twice; one copy is applied, the other rejected.
- mid-lab change: every corrected line records Finance's reason in correction_reason.
- finding 11: refund corrections point to order lines that don't exist, and a refund is
  not a promotion discount; they are rejected with the reason and listed for Finance.
Every correction is either applied or stored in rejected_rows with the reason. The
applied ones are also listed in applied_corrections, so reconcile.py checks the
corrections against what was actually applied, not against matching values.
Rerunning gives the same result: each correction sets a value, it never adds to one.
"""

import argparse

import schemas
import settings
import tables
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

SOURCE = "corrections"
KEYS = schemas.ORDER_LINE_KEYS


def read_corrections(spark, base: str) -> DataFrame:
    """Check and read Finance's list, keeping each raw row as JSON for rejected rows."""
    path = f"{base}/corrections/finance_corrections.csv"
    schemas.check_csv_header(path, schemas.CORRECTION_COLUMNS)
    raw = (
        spark.read.option("header", True)
        .option("mode", "FAILFAST")  # stop on any value that doesn't fit its column type
        .schema(schemas.spark_schema(schemas.CORRECTION_COLUMNS))
        .csv(path)
    )
    return raw.withColumn("record", F.to_json(F.struct(*raw.columns), {"ignoreNullFields": "false"})).withColumn(
        "record_month", F.coalesce(F.date_format("raised_on", "yyyy-MM"), F.lit("unknown"))
    )


def reject_reason():
    """The first check a correction fails, or null when it passes them all."""
    line_value = F.col("quantity") * F.col("unit_price_ghs")
    return (
        F.when(
            F.col("order_id").isNull() | F.col("line_no").isNull() | F.col("correct_discount_ghs").isNull(),
            schemas.REASON_MISSING_CORRECTION_FIELDS,
        )
        .when(F.col("correct_discount_ghs") < 0, schemas.REASON_NEGATIVE_CORRECTION)
        .when(F.col("line_found").isNull(), schemas.REASON_LINE_NOT_FOUND)
        .when(
            F.col("reason").isNull() | (F.col("reason") != schemas.PROMO_CORRECTION_REASON),
            schemas.REASON_NOT_PROMO_CORRECTION,
        )
        .when(F.col("promo_code").isNull(), schemas.REASON_LINE_WITHOUT_PROMO)
        .when(F.col("correct_discount_ghs") > line_value, schemas.REASON_CORRECTION_TOO_LARGE)
    )


def build(spark, base: str, order_lines: DataFrame):
    """Return (corrections to apply, rejected rows, raw row count)."""
    corrections = read_corrections(spark, base)
    lines = order_lines.select(*KEYS, "quantity", "unit_price_ghs", "promo_code", F.lit(True).alias("line_found"))
    rows = corrections.join(lines, KEYS, "left").withColumn("reason_rejected", reject_reason())

    passed = rows.filter(F.col("reason_rejected").isNull())
    failed = rows.filter(F.col("reason_rejected").isNotNull())

    # One correction per order line (finding 12). Identical copies: keep the latest raised.
    # Copies that disagree on the discount: apply none, because there is no way to tell which is right.
    same_line = Window.partitionBy(*KEYS)
    latest_first = same_line.orderBy(F.col("raised_on").desc_nulls_last(), "record")
    ranked = passed.withColumn(
        "distinct_discounts", F.size(F.collect_set("correct_discount_ghs").over(same_line))
    ).withColumn("copy_rank", F.row_number().over(latest_first))
    to_apply = ranked.filter((F.col("distinct_discounts") == 1) & (F.col("copy_rank") == 1)).select(
        *KEYS, "correct_discount_ghs", F.col("reason").alias("correction_reason")
    )
    duplicates = ranked.filter((F.col("distinct_discounts") > 1) | (F.col("copy_rank") > 1)).withColumn(
        "reason_rejected",
        F.when(F.col("distinct_discounts") > 1, schemas.REASON_CONFLICTING_CORRECTIONS).otherwise(
            schemas.REASON_COPY_OF_CORRECTION
        ),
    )

    rejected = tables.rejected_rows(failed, duplicates, reason_column="reason_rejected")
    return to_apply, rejected, corrections.count()


def run(spark, dataset: str) -> dict:
    """Apply every valid correction. Returns the counts for the run log."""
    base = settings.source_path(dataset)
    tables.ensure_tables(spark)

    to_apply, rejected, raw_count = build(spark, base, spark.table(settings.ORDER_LINES_TABLE))
    # The corrections were worked out by reading order_lines, the table the MERGE changes.
    # localCheckpoint() computes them now and cuts that link, so the MERGE's source no
    # longer refers to its own target (Spark 4 can't plan a MERGE whose source does).
    to_apply = to_apply.localCheckpoint()
    rejected = rejected.persist()
    counts = {"raw": raw_count, "applied": to_apply.count(), "rejected": rejected.count()}
    # Checked before the MERGE, so order_lines never shows a set of corrections that doesn't add up.
    if counts["raw"] != counts["applied"] + counts["rejected"]:
        raise ValueError(f"Correction counts do not add up: {counts}. Stopped before writing.")

    to_apply.createOrReplaceTempView("corrections_to_apply")
    spark.sql(f"""
        MERGE INTO {settings.ORDER_LINES_TABLE} AS line
        USING corrections_to_apply AS fix
        ON line.order_id = fix.order_id AND line.line_no = fix.line_no
        WHEN MATCHED THEN UPDATE SET
            line.discount_ghs = fix.correct_discount_ghs,
            line.correction_reason = fix.correction_reason
    """)
    tables.replace_rejected(spark, rejected, SOURCE)
    # The list of what was applied, replaced whole each run, for reconcile.py.
    to_apply.withColumn("applied_at", F.current_timestamp()).writeTo(settings.APPLIED_CORRECTIONS_TABLE).using(
        "iceberg"
    ).createOrReplace()

    # Check the MERGE: every applied correction must now be the line's discount, with its reason.
    now_correct = (
        spark.table(settings.ORDER_LINES_TABLE)
        .join(to_apply.withColumnRenamed("correction_reason", "expected_reason"), KEYS)
        .filter(
            (F.col("discount_ghs") == F.col("correct_discount_ghs"))
            & (F.col("correction_reason") == F.col("expected_reason"))
        )
        .count()
    )
    rejected.unpersist()

    # The MERGE itself can only be checked after it ran; a failure stops the run before the report.
    if now_correct != counts["applied"]:
        raise ValueError(f"Only {now_correct} of {counts['applied']} corrections show in order_lines after the MERGE.")
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Apply Finance's discount corrections to order_lines.")
    parser.add_argument("--dataset", choices=settings.DATASETS, default="history")
    args = parser.parse_args()

    with (
        settings.holding_run_lock(f"apply_corrections on {args.dataset}"),
        settings.spark_session("apply_corrections") as spark,
    ):
        print("apply_corrections finished:", run(spark, args.dataset))
