"""Check the curated tables together, after every load and correction, before any report is built.

Two kinds of checks:
- Must hold: if any fails, the stage fails and the pipeline stops, so no report is built
  on data that doesn't add up. Every failed check is listed, not only the first.
- Reported: numbers worth knowing that don't stop the pipeline (for example, purchases
  with no matching order line). They go into the run log with the other counts.
Raw rows are counted from the files' own metadata (Parquet footers), so recounting
100 million events takes seconds, not a full read.

A one-month run (--month) checks the event ids of that month only, and skips the
reported-only purchase checks, because those are the two that read all 108 million
events. Every other check still covers whole tables: they are quick, and a month's
reload must not have changed anything outside it. A repeated event is always an exact
copy (data_findings.md, finding 3), so both copies are in the same month.
"""

import argparse

import pyarrow.parquet as pq
import schemas
import settings
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def raw_parquet_rows(folder: str, versions: dict) -> int:
    """Count the rows in every Parquet file under a folder, from each file's footer.

    Every file is first checked against the schema contract. The footer stores the
    row count, so nothing else in the file is read.
    """
    files = schemas.parquet_files(folder)
    schemas.group_files_by_version(files, versions)
    return sum(pq.read_metadata(path).num_rows for path in files)


def rejected_count(spark, source: str) -> int:
    """How many rows rejected_rows holds for one source."""
    return spark.table(settings.REJECTED_ROWS_TABLE).filter(F.col("source") == source).count()


def corrections_not_in_order_lines(applied: DataFrame, orders: DataFrame) -> DataFrame:
    """Applied corrections whose line is missing, or lacks the corrected discount or its reason."""
    expected = applied.select(*schemas.ORDER_LINE_KEYS, "correct_discount_ghs", F.col("correction_reason").alias("why"))
    return expected.join(orders, schemas.ORDER_LINE_KEYS, "left").filter(
        F.col("discount_ghs").isNull()
        | (F.col("discount_ghs") != F.col("correct_discount_ghs"))
        | ~F.col("correction_reason").eqNullSafe(F.col("why"))
    )


def reasons_without_correction(orders: DataFrame, applied: DataFrame) -> DataFrame:
    """Order lines that carry a correction reason with no applied correction behind it (mid-lab change)."""
    return orders.filter(F.col("correction_reason").isNotNull()).join(applied, schemas.ORDER_LINE_KEYS, "left_anti")


def run(spark, dataset: str, month: str | None = None) -> dict:
    """Run every check. Returns the counts for the run log, or stops if a must-hold check fails."""
    base = settings.source_path(dataset)
    orders = spark.table(settings.ORDER_LINES_TABLE)
    events = spark.table(settings.EVENTS_TABLE)
    products = spark.table(settings.PRODUCTS_TABLE)
    promotions = spark.table(settings.PROMOTIONS_TABLE)

    counts = {}
    failures = []

    def must_equal(name, actual, expected):
        counts[name] = actual
        if actual != expected:
            failures.append(f"{name} is {actual}, expected {expected}")

    # 1. Every raw row is either in a curated table or in rejected_rows.
    raw_orders = raw_parquet_rows(f"{base}/orders", schemas.ORDER_VERSIONS)
    raw_events = raw_parquet_rows(f"{base}/clickstream", {**schemas.OLD_EVENT_VERSIONS, **schemas.NEW_EVENT_VERSIONS})
    counts["raw_orders"], counts["raw_events"] = raw_orders, raw_events
    must_equal("order_lines_plus_rejected", orders.count() + rejected_count(spark, "orders"), raw_orders)
    must_equal("events_plus_rejected", events.count() + rejected_count(spark, "events"), raw_events)

    # 2. Corrections: every one is either visible in order_lines or rejected.
    corrections_path = f"{base}/corrections/finance_corrections.csv"
    schemas.check_csv_header(corrections_path, schemas.CORRECTION_COLUMNS)  # the header must list them in order
    corrections = (
        spark.read.option("header", True)
        .option("mode", "FAILFAST")
        .schema(schemas.spark_schema(schemas.CORRECTION_COLUMNS))
        .csv(corrections_path)
    )
    # The applied list comes from the corrections stage itself, so a rejected correction
    # whose value happens to match a line is not counted as applied.
    applied = spark.table(settings.APPLIED_CORRECTIONS_TABLE)
    counts["raw_corrections"] = corrections.count()
    must_equal(
        "corrections_applied_plus_rejected",
        applied.count() + rejected_count(spark, "corrections"),
        counts["raw_corrections"],
    )
    must_equal("applied_corrections_not_in_order_lines", corrections_not_in_order_lines(applied, orders).count(), 0)
    must_equal("corrected_lines_not_in_applied", reasons_without_correction(orders, applied).count(), 0)

    # 3. Keys are unique.
    must_equal("repeated_order_line_keys", orders.count() - orders.select("order_id", "line_no").distinct().count(), 0)
    checked_events = events
    if month:
        start, end = settings.month_bounds(settings.check_month(month))
        checked_events = events.filter((F.col("event_ts") >= start) & (F.col("event_ts") < end))
    must_equal("repeated_event_ids", checked_events.count() - checked_events.select("event_id").distinct().count(), 0)

    # 4. Order lines refer to things that exist.
    must_equal("order_lines_unknown_product", orders.join(products, "product_id", "left_anti").count(), 0)
    must_equal(
        "order_lines_unknown_promo_code",
        orders.filter(F.col("promo_code").isNotNull() & (F.col("promo_code") != schemas.FREE_ITEM_CODE))
        .join(promotions, "promo_code", "left_anti")
        .count(),
        0,
    )

    # 5. No promotion line is left with a 0.00 discount (finding 4).
    must_equal(
        "promo_lines_zero_discount",
        orders.filter(
            F.col("promo_code").isNotNull()
            & (F.col("promo_code") != schemas.FREE_ITEM_CODE)
            & (F.col("discount_ghs") == 0)
        ).count(),
        0,
    )

    # 6. On full runs. Reported only: purchases and orders that don't meet (a purchase event
    # without an order line, or an order without a purchase event, is worth knowing but not
    # wrong by itself). Checked: the reseller rule still matches its account.
    if not month:
        purchase = schemas.EVENT_TYPE_NAMES["purchase"]
        purchases = events.filter(F.col("event_type") == purchase).select("order_id").distinct()
        order_ids = orders.select("order_id").distinct()
        counts["purchases_without_order"] = purchases.join(order_ids, "order_id", "left_anti").count()
        counts["orders_without_purchase"] = order_ids.join(purchases, "order_id", "left_anti").count()
        # The reseller rule matches customers by id (ADR-001). If ids were ever re-keyed, it would
        # silently match no one and the reseller's bulk orders would flow into every promotion.
        reseller = F.col("customer_id").isin(schemas.RESELLER_CUSTOMER_IDS)
        counts["reseller_order_lines"] = orders.filter(reseller).count()
        if counts["reseller_order_lines"] == 0:
            raise ValueError(
                "No order line belongs to the reseller account (schemas.RESELLER_CUSTOMER_IDS): the reseller "
                "rule matches no one, so its bulk orders would count as promotion sales. Check the id (ADR-001)."
            )

    if failures:
        raise ValueError("Reconciliation failed: " + "; ".join(failures) + ".")
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Check the curated tables against the raw files and each other.")
    parser.add_argument("--dataset", choices=settings.DATASETS, default="history")
    parser.add_argument("--month", help="Check the event ids of one month only, for example 2025-11.")
    args = parser.parse_args()

    spark = settings.get_spark("reconcile")
    print("reconcile finished:", run(spark, args.dataset, args.month))
    spark.stop()
