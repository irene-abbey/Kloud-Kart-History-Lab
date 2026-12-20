"""Load the order exports into the curated order_lines table.

Fixes from data_findings.md:
- finding 7: customer_id is a number in early exports and text (C plus 7 digits)
  later; both become the same whole number.
- finding 1: November 2025 was exported twice; only the latest export of each
  order line is kept, and the older copy is recorded as rejected.
Run on its own, this stage puts back the exported discounts, without Finance's
corrections; run it through run_pipeline.py, which runs the stages in order.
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
    in_history = tables.time_range("order_ts", None)
    return (
        F.when(F.col("order_id").isNull() | F.col("line_no").isNull(), schemas.REASON_MISSING_ORDER_KEY)
        .when(~F.col("customer_ok"), schemas.REASON_BAD_CUSTOMER_ID)
        .when(F.col("product_id").isNull(), schemas.REASON_MISSING_PRODUCT)
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), schemas.REASON_BAD_QUANTITY)
        .when(
            F.col("unit_price_ghs").isNull()
            | (F.col("unit_price_ghs") < 0)
            | F.col("discount_ghs").isNull()
            | (F.col("discount_ghs") < 0),
            schemas.REASON_BAD_PRICE_OR_DISCOUNT,
        )
        .when(F.col("order_ts").isNull() | ~in_history, schemas.REASON_ORDER_TIME_OUTSIDE_HISTORY)
        .when(F.col("status").isNull() | ~F.col("status").isin(schemas.KNOWN_STATUSES), schemas.REASON_UNKNOWN_STATUS)
        .when(
            F.col("channel").isNull() | ~F.col("channel").isin(schemas.KNOWN_CHANNELS), schemas.REASON_UNKNOWN_CHANNEL
        )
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
    latest_first = Window.partitionBy(*schemas.ORDER_LINE_KEYS).orderBy(
        F.col("exported_at").desc(), F.col("export_date").desc()
    )
    ranked = rows.withColumn("export_rank", F.when(has_key, F.row_number().over(latest_first)).otherwise(1))
    latest = ranked.filter(F.col("export_rank") == 1)
    clean = latest.filter(F.col("reason").isNull()).select(*COLUMNS)
    failed = latest.filter(F.col("reason").isNotNull())
    superseded = ranked.filter(F.col("export_rank") > 1).withColumn("reason", F.lit(schemas.REASON_SUPERSEDED_EXPORT))
    rejected = tables.rejected_rows(failed, superseded)
    return clean, rejected


def out_of_range(lines: DataFrame, products: DataFrame) -> DataFrame:
    """The lines priced more than PRICE_RANGE_FACTOR times above or below their product's list
    price, or discounted by more than their value: prices that have changed unit or meaning."""
    factor = settings.PRICE_RANGE_FACTOR
    price, listed = F.col("unit_price_ghs"), F.col("list_price_ghs")
    return lines.join(products.select("product_id", "list_price_ghs"), "product_id", "left").filter(
        (price > listed * factor)
        | ((price > 0) & (price * factor < listed))
        | (F.col("discount_ghs") > price * F.col("quantity"))
    )


def stop_on_prices_out_of_range(clean: DataFrame, products: DataFrame, loaded: int) -> int:
    """Stop before writing if more than MAX_OUT_OF_RANGE_SHARE of the lines are out of range;
    otherwise return the count, which the run log keeps so a drift under the limit stays visible."""
    found = out_of_range(clean, products).count()
    if found > settings.MAX_OUT_OF_RANGE_SHARE * loaded:
        raise ValueError(
            f"{found} of {loaded} order lines are priced over {settings.PRICE_RANGE_FACTOR} times away from their "
            "product's list price, or discounted by more than their value: prices may have changed unit or "
            "meaning. Stopped before writing; see runbooks/recovery.md, section 8."
        )
    return found


def build(spark, base: str, month: str | None = None):
    """Return (clean order lines, rejected rows, raw row count) for all months or one month."""
    exported = read_exports(spark, base)
    in_period = exported.filter(F.col("record_month") == month) if month else exported
    checked = in_period.withColumn("reason", reject_reason())
    clean, rejected = split_latest(checked)
    return clean, rejected, checked.count()


def run(spark, dataset: str, month: str | None = None) -> dict:
    """Load order lines for all months, or replace one month. Returns the counts for the run log."""
    base = settings.source_path(dataset)
    if month:
        settings.check_month(month)
    tables.ensure_tables(spark)

    clean, rejected, raw_count = build(spark, base, month)
    clean = clean.persist()
    rejected = rejected.persist()
    counts = {"raw": raw_count, "loaded": clean.count(), "rejected": rejected.count()}
    if counts["loaded"] == 0:
        raise ValueError(
            f"No order lines passed the checks for {month or 'the whole history'}. Stopped before writing."
        )
    # Checked before writing, so a table that doesn't add up is never visible.
    if counts["raw"] != counts["loaded"] + counts["rejected"]:
        raise ValueError(f"Order line counts do not add up: {counts}. Stopped before writing.")
    tables.stop_on_unknown_values(rejected, "order lines")
    counts["prices_out_of_range"] = stop_on_prices_out_of_range(
        clean, spark.table(settings.PRODUCTS_TABLE), counts["loaded"]
    )

    # Replaces the run's month (or the whole history) and leaves the other months alone.
    # Reloaded lines carry no correction until apply_corrections runs.
    clean.withColumn("correction_reason", F.lit(None).cast("string")).writeTo(settings.ORDER_LINES_TABLE).overwrite(
        tables.time_range("order_ts", month)
    )
    tables.replace_rejected(spark, rejected, SOURCE, month)
    clean.unpersist()
    rejected.unpersist()
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Load the order exports into the lake.")
    parser.add_argument("--dataset", choices=settings.DATASETS, default="history")
    parser.add_argument("--month", help="Reprocess one month only, for example 2025-11.")
    parser.add_argument(
        "--without-corrections",
        action="store_true",
        help="required: reloading order lines puts back the exported discounts and undoes Finance's corrections",
    )
    args = parser.parse_args()
    if not args.without_corrections:
        parser.error(
            "on its own this stage undoes Finance's corrections on the lines it reloads. Use run_pipeline.py "
            "(--from-stage load_order_lines), or add --without-corrections and run apply_corrections.py after."
        )

    with settings.holding_run_lock(f"load_order_lines on {args.dataset}"):
        with settings.spark_session("load_order_lines") as spark:
            print("load_order_lines finished:", run(spark, args.dataset, args.month))
        print("Order lines now hold the exported discounts, without Finance's corrections: run apply_corrections.py.")
