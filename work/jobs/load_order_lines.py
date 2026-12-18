"""Load the order exports into the curated order_lines table.

Fixes from data_findings.md:
- finding 7: customer_id is a number in early exports and text (C plus 7 digits)
  later; both become the same whole number.
- finding 1: November 2025 was exported twice; only the latest export of each
  order line is kept, and the older copy is recorded as rejected.
Run on its own, this stage puts back the exported discounts, so apply_corrections
must run after it; run_pipeline.py does both in order.
Rows that fail a check are kept out of the table and stored in rejected_rows
with the reason, so every raw row is accounted for.
"""

import argparse

import schemas
import settings
import tables
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

SOURCE = "orders"
# The order statuses, defined once: build_promo_performance.py imports DELIVERED and PENDING.
DELIVERED = "delivered"
PENDING = "pending"
KNOWN_STATUSES = [DELIVERED, PENDING, "cancelled", "returned"]
KNOWN_CHANNELS = ["web", "app", "whatsapp"]
TEXT_CUSTOMER_ID = r"^C[0-9]{7}$"

COLUMNS = [
    "order_id",
    "line_no",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price_ghs",
    "discount_ghs",
    "promo_code",
    "order_ts",
    "channel",
    "city",
    "status",
    "exported_at",
    "export_date",
]


def read_exports(spark, base: str) -> DataFrame:
    """Check every order export, read each version with its own schema, and combine them.

    Adds record (the raw row as JSON, for rejected rows), export_date (from the
    folder name) and customer_ok (False when a text customer id has the wrong format).
    """
    groups = schemas.group_files_by_version(schemas.parquet_files(f"{base}/orders"), schemas.ORDER_VERSIONS)
    parts = []
    for version, files in groups.items():
        raw = (
            spark.read.schema(schemas.spark_schema(schemas.ORDER_VERSIONS[version]))
            .parquet(*files)
            .select("*", F.col("_metadata.file_path").alias("source_file"))
        )
        raw = raw.withColumn("record", F.to_json(F.struct(*[c for c in raw.columns if c != "source_file"])))
        if version == "text_customer_id":
            customer_ok = F.coalesce(F.col("customer_id").rlike(TEXT_CUSTOMER_ID), F.lit(False))
            customer_id = F.when(customer_ok, F.regexp_replace("customer_id", "^C", "").cast("long"))
        else:
            customer_ok = F.col("customer_id").isNotNull()
            customer_id = F.col("customer_id")
        parts.append(
            raw.withColumn("customer_ok", customer_ok)
            .withColumn("customer_id", customer_id.cast("long"))
            .withColumn(
                "export_date", F.to_date(F.regexp_extract("source_file", r"export_date=(\d{4}-\d{2}-\d{2})", 1))
            )
            .withColumn("order_ts", F.col("order_ts").cast("timestamp"))
            .withColumn("exported_at", F.col("exported_at").cast("timestamp"))
            .drop("source_file")
        )
    combined = parts[0]
    for part in parts[1:]:
        combined = combined.unionByName(part)
    return combined.withColumn("record_month", F.coalesce(F.date_format("order_ts", "yyyy-MM"), F.lit("unknown")))


def reject_reason():
    """The first check a row fails, or null when it passes them all."""
    in_history = (F.col("order_ts") >= F.lit(settings.HISTORY_START).cast("timestamp")) & (
        F.col("order_ts") < F.lit(settings.HISTORY_END).cast("timestamp")
    )
    return (
        F.when(F.col("order_id").isNull() | F.col("line_no").isNull(), "missing order_id or line_no")
        .when(~F.col("customer_ok"), "customer_id missing or not in the C plus 7 digits format")
        .when(F.col("product_id").isNull(), "missing product_id")
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "quantity missing or not positive")
        .when(
            F.col("unit_price_ghs").isNull()
            | (F.col("unit_price_ghs") < 0)
            | F.col("discount_ghs").isNull()
            | (F.col("discount_ghs") < 0),
            "price or discount missing or negative",
        )
        .when(F.col("order_ts").isNull() | ~in_history, "order time missing or outside the history period")
        .when(F.col("status").isNull() | ~F.col("status").isin(KNOWN_STATUSES), "unknown status")
        .when(F.col("channel").isNull() | ~F.col("channel").isin(KNOWN_CHANNELS), "unknown channel")
    )


def split_latest(rows: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (clean rows, rejected rows) from rows that carry a reason column.

    The latest export of each order line decides (finding 1): it is ranked first,
    before any check, so if the latest export fails a check the line is rejected
    rather than an older, out-of-date export being loaded in its place. Every older
    export is rejected as superseded. Rows without a key can't be ranked and are
    rejected with their own reason.
    """
    has_key = F.col("order_id").isNotNull() & F.col("line_no").isNotNull()
    latest_first = Window.partitionBy("order_id", "line_no").orderBy(
        F.col("exported_at").desc(), F.col("export_date").desc()
    )
    ranked = rows.withColumn("export_rank", F.when(has_key, F.row_number().over(latest_first)).otherwise(1))
    latest = ranked.filter(F.col("export_rank") == 1)
    clean = latest.filter(F.col("reason").isNull()).select(*COLUMNS)
    failed = latest.filter(F.col("reason").isNotNull())
    superseded = ranked.filter(F.col("export_rank") > 1).withColumn(
        "reason", F.lit("superseded by a later export of the same order line")
    )
    rejected = failed.unionByName(superseded).select("record_month", "reason", "record")
    return clean, rejected


def build(spark, base: str, month: str | None = None):
    """Return (clean order lines, rejected rows, raw row count) for all months or one month."""
    rows = read_exports(spark, base)
    if month:
        rows = rows.filter(F.col("record_month") == month)
    rows = rows.withColumn("reason", reject_reason())
    clean, rejected = split_latest(rows)
    return clean, rejected, rows.count()


def run(spark, dataset: str, month: str | None = None) -> dict:
    """Load order lines for all months, or replace one month. Returns the counts for the run log."""
    base = settings.source_path(dataset)
    if month:
        settings.check_month(month)
    tables.ensure_tables(spark)

    clean, rejected, raw_count = build(spark, base, month)
    clean = clean.persist()
    rejected = rejected.persist()
    if clean.count() == 0:
        raise ValueError(
            f"No order lines passed the checks for {month or 'the whole history'}. Stopped before writing."
        )

    # Replaces only the months present in clean, so a one-month run leaves the others alone.
    clean.writeTo(settings.ORDER_LINES_TABLE).overwritePartitions()
    rejected_count = tables.replace_rejected(spark, rejected, SOURCE, month)
    counts = {"raw": raw_count, "loaded": clean.count(), "rejected": rejected_count}
    clean.unpersist()
    rejected.unpersist()

    if counts["raw"] != counts["loaded"] + counts["rejected"]:
        raise ValueError(f"Order lines don't reconcile: {counts}.")
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Load the order exports into the lake.")
    parser.add_argument("--dataset", choices=settings.DATASETS, default="history")
    parser.add_argument("--month", help="Reprocess one month only, for example 2025-11.")
    args = parser.parse_args()

    spark = settings.get_spark("load_order_lines")
    print("load_order_lines finished:", run(spark, args.dataset, args.month))
    # Reloading order lines puts back the discounts as exported, which undoes Finance's
    # corrections on those lines until apply_corrections runs again.
    print("Order lines now hold the exported discounts. Run apply_corrections.py next, or use run_pipeline.py.")
    spark.stop()
