"""Build promo_performance: one row per promotion, its results, and its lift over comparable ordinary hours.

Decisions (each recorded in an ADR):
- A sale belongs to the hour of its purchase event, not its order time, because orders are
  stamped up to an hour after the purchase (data_findings.md, finding 5). An order with no
  purchase event falls back to its order time.
- Revenue counts delivered lines only. Pending lines are shown separately as
  pending_revenue_ghs (finding 6); cancelled and returned lines count as neither.
  orders counts orders with a delivered or pending line, so lift_orders measures
  demand and lift_revenue measures delivered value: the two describe different
  groups of orders on purpose (ADR-002).
- The baseline is the same hours on the same weekday in the 4 weeks before the promotion.
  A baseline week is left out if any of its hours falls before the history, on 12 or 13 July
  2025 (finding 9), or inside another promotion that covers the same products, so the
  baseline never includes a promotion.
- A result is marked unreliable in the table itself when it rests on too few orders or too
  few baseline weeks, with the reason written next to it.
- overlaps_with lists the other promotions running in the same hours on the same products;
  their results share those orders.
Every promotion starts and ends on the hour, so everything is first summed per hour and
category; each promotion then only adds up a few hourly rows. That is checked, not assumed.
"""

import argparse

import load_events
import settings
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

BASELINE_WEEKS = 4
# Days with almost no activity, never used as ordinary days (finding 9).
EXCLUDED_DAYS = ["2025-07-12", "2025-07-13"]
# Below these, a lift is too noisy to act on: one order more or less moves it by several percent.
MIN_ORDERS = 30
MIN_BASELINE_WEEKS = 2
ALL_PRODUCTS = "ALL"  # the promotion calendar's category for promotions on the whole store

VIEW = load_events.EVENT_TYPE_NAMES["page_view"]
CART_ADD = load_events.EVENT_TYPE_NAMES["cart_add"]
PURCHASE = load_events.EVENT_TYPE_NAMES["purchase"]
MEASURES = ["views", "cart_adds", "purchases", "orders", "revenue_ghs", "pending_revenue_ghs", "discount_ghs"]


def with_all_products(hourly: DataFrame, sums: list) -> DataFrame:
    """Add rows for the whole store (category ALL) next to the per-category rows."""
    whole_store = (
        hourly.groupBy("hour").agg(*[F.sum(c).alias(c) for c in sums]).withColumn("category", F.lit(ALL_PRODUCTS))
    )
    return hourly.unionByName(whole_store)


def hourly_orders(order_lines: DataFrame, events: DataFrame, products: DataFrame) -> DataFrame:
    """Orders, revenue, pending revenue and discounts per hour of purchase and category."""
    purchase_time = (
        events.filter((F.col("event_type") == PURCHASE) & F.col("order_id").isNotNull())
        .groupBy("order_id")
        .agg(F.min("event_ts").alias("purchase_ts"))
    )
    line_value = F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")
    lines = (
        order_lines.join(purchase_time, "order_id", "left")
        .join(products.select("product_id", "category"), "product_id", "left")
        .withColumn("hour", F.date_trunc("hour", F.coalesce("purchase_ts", "order_ts")))
        .withColumn("delivered", F.col("status") == "delivered")
        .withColumn("pending", F.col("status") == "pending")
    )

    def per_hour(keys):
        return lines.groupBy(*keys).agg(
            F.countDistinct(F.when(F.col("delivered") | F.col("pending"), F.col("order_id"))).alias("orders"),
            F.sum(F.when(F.col("delivered"), line_value).otherwise(0)).alias("revenue_ghs"),
            F.sum(F.when(F.col("pending"), line_value).otherwise(0)).alias("pending_revenue_ghs"),
            F.sum(F.when(F.col("delivered"), F.col("discount_ghs")).otherwise(0)).alias("discount_ghs"),
        )

    # Orders are counted separately for the whole store: an order with lines in two
    # categories is one order, not two, so the categories can't simply be added up.
    return per_hour(["hour", "category"]).unionByName(per_hour(["hour"]).withColumn("category", F.lit(ALL_PRODUCTS)))


def hourly_events(events: DataFrame, products: DataFrame) -> DataFrame:
    """Views, cart adds and purchase events per hour and category."""
    counted = (
        events.filter(F.col("event_type").isin(VIEW, CART_ADD, PURCHASE))
        .join(products.select("product_id", "category"), "product_id", "left")
        .groupBy(F.date_trunc("hour", "event_ts").alias("hour"), "category")
        .agg(
            F.sum((F.col("event_type") == VIEW).cast("long")).alias("views"),
            F.sum((F.col("event_type") == CART_ADD).cast("long")).alias("cart_adds"),
            F.sum((F.col("event_type") == PURCHASE).cast("long")).alias("purchases"),
        )
    )
    return with_all_products(counted, ["views", "cart_adds", "purchases"])


def window_hours(promotions: DataFrame) -> DataFrame:
    """Every hour of every promotion (week 0) and of its baseline weeks (1 to BASELINE_WEEKS before)."""
    hours = promotions.select(
        "promo_code",
        "category",
        F.explode(
            F.sequence("starts_at", F.col("ends_at") - F.expr("INTERVAL 1 HOUR"), F.expr("INTERVAL 1 HOUR"))
        ).alias("promo_hour"),
    )
    weeks = F.explode(F.sequence(F.lit(0), F.lit(BASELINE_WEEKS))).alias("week")
    return (
        hours.select("*", weeks)
        .withColumn("hour", F.col("promo_hour") - F.make_dt_interval(F.col("week") * 7))
        .drop("promo_hour")
    )


def baseline_week_problems(hours: DataFrame, promotions: DataFrame) -> DataFrame:
    """For each promotion's baseline week, whether it must be left out (True) or can be used (False)."""
    promo_hours = (
        window_hours(promotions)
        .filter(F.col("week") == 0)
        .select(F.col("category").alias("other_category"), F.col("hour").alias("other_hour"))
        .distinct()
    )
    overlaps_promotion = (
        (F.col("other_category") == F.col("category"))
        | (F.col("other_category") == ALL_PRODUCTS)
        | (F.col("category") == ALL_PRODUCTS)
    )
    flagged = (
        hours.filter(F.col("week") > 0)
        .join(promo_hours, (F.col("hour") == F.col("other_hour")) & overlaps_promotion, "left")
        .withColumn(
            "bad_hour",
            F.col("other_hour").isNotNull()
            | (F.col("hour") < F.lit(settings.HISTORY_START).cast("timestamp"))
            | F.to_date("hour").isin([F.lit(day).cast("date") for day in EXCLUDED_DAYS]),
        )
    )
    return flagged.groupBy("promo_code", "week").agg(F.max("bad_hour").alias("left_out"))


def concurrent_promotions(hours: DataFrame) -> DataFrame:
    """For each promotion, the other promotions running in the same hours on the same
    products (same category, or either store-wide). Their results share those orders,
    so neither lift can be credited to one promotion alone."""
    own = hours.filter(F.col("week") == 0).select("promo_code", "category", "hour")
    other = own.select(
        F.col("promo_code").alias("other_code"), F.col("category").alias("other_category"), F.col("hour")
    )
    same_products = (
        (F.col("other_category") == F.col("category"))
        | (F.col("other_category") == ALL_PRODUCTS)
        | (F.col("category") == ALL_PRODUCTS)
    )
    return (
        own.join(other, "hour")
        .filter(same_products & (F.col("other_code") != F.col("promo_code")))
        .groupBy("promo_code")
        .agg(F.concat_ws(", ", F.array_sort(F.collect_set("other_code"))).alias("overlaps_with"))
    )


def build(order_lines: DataFrame, events: DataFrame, products: DataFrame, promotions: DataFrame) -> DataFrame:
    """Return one row per promotion with its results, its baseline and its lift."""
    misaligned = promotions.filter(
        (F.date_trunc("hour", "starts_at") != F.col("starts_at"))
        | (F.date_trunc("hour", "ends_at") != F.col("ends_at"))
    ).count()
    if misaligned:
        raise ValueError(f"{misaligned} promotions don't start and end on the hour; hourly sums would be wrong.")

    hourly = (
        hourly_events(events, products)
        .join(hourly_orders(order_lines, events, products), ["hour", "category"], "full")
        .fillna(0, subset=MEASURES)
    )
    hours = window_hours(promotions)
    per_week = (
        hours.join(hourly, ["hour", "category"], "left")
        .groupBy("promo_code", "week")
        .agg(*[F.coalesce(F.sum(m), F.lit(0)).alias(m) for m in MEASURES])
    )
    usable = baseline_week_problems(hours, promotions).filter(~F.col("left_out")).select("promo_code", "week")

    promo = per_week.filter(F.col("week") == 0).drop("week")
    baseline = (
        per_week.join(usable, ["promo_code", "week"])
        .groupBy("promo_code")
        .agg(F.count("*").alias("baseline_weeks"), *[F.avg(m).alias(f"baseline_{m}") for m in MEASURES])
    )

    def lift(measure):
        base = F.col(f"baseline_{measure}")
        return F.when(base > 0, F.round(F.col(measure).cast("double") / base.cast("double") - 1, 4))

    too_few = F.concat_ws(
        "; ",
        F.when(
            F.col("baseline_weeks") < MIN_BASELINE_WEEKS,
            F.lit(f"fewer than {MIN_BASELINE_WEEKS} usable baseline weeks"),
        ),
        F.when(F.col("orders") < MIN_ORDERS, F.lit(f"fewer than {MIN_ORDERS} orders in the promotion")),
        F.when(
            F.col("baseline_orders") < MIN_ORDERS, F.lit(f"fewer than {MIN_ORDERS} orders in an average baseline week")
        ),
    )
    return (
        promotions.select("promo_code", "promo_name", "category", "discount_pct", "starts_at", "ends_at")
        .join(promo, "promo_code", "left")
        .join(baseline, "promo_code", "left")
        .join(concurrent_promotions(hours), "promo_code", "left")
        .fillna(0, subset=["baseline_weeks"])
        .withColumn("view_to_purchase", F.when(F.col("views") > 0, F.round(F.col("purchases") / F.col("views"), 4)))
        .withColumn("lift_views", lift("views"))
        .withColumn("lift_orders", lift("orders"))
        .withColumn("lift_revenue", lift("revenue_ghs"))
        .withColumn("reliability_note", F.when(too_few != "", too_few))
        .withColumn("reliable", F.col("reliability_note").isNull())
        .select(
            "promo_code",
            "promo_name",
            "category",
            "discount_pct",
            "starts_at",
            "ends_at",
            "views",
            "cart_adds",
            "purchases",
            "view_to_purchase",
            "orders",
            F.col("revenue_ghs").cast("decimal(14, 2)").alias("revenue_ghs"),
            F.col("pending_revenue_ghs").cast("decimal(14, 2)").alias("pending_revenue_ghs"),
            F.col("discount_ghs").cast("decimal(14, 2)").alias("discount_ghs"),
            "baseline_weeks",
            F.round("baseline_views", 1).alias("baseline_views"),
            F.round("baseline_orders", 1).alias("baseline_orders"),
            F.col("baseline_revenue_ghs").cast("decimal(14, 2)").alias("baseline_revenue_ghs"),
            F.col("baseline_pending_revenue_ghs").cast("decimal(14, 2)").alias("baseline_pending_revenue_ghs"),
            "lift_views",
            "lift_orders",
            "lift_revenue",
            "reliable",
            "reliability_note",
            "overlaps_with",
        )
        .orderBy("starts_at")
    )


def run(spark, dataset: str) -> dict:
    """Rebuild promo_performance from the curated tables. Returns the counts for the run log."""
    settings.source_path(dataset)  # stops early on an unknown dataset
    promotions = spark.table(settings.PROMOTIONS_TABLE)
    performance = build(
        spark.table(settings.ORDER_LINES_TABLE),
        spark.table(settings.EVENTS_TABLE),
        spark.table(settings.PRODUCTS_TABLE),
        promotions,
    ).persist()

    rows = performance.count()
    if rows != promotions.count():
        raise ValueError(
            f"promo_performance has {rows} rows for {promotions.count()} promotions. Stopped before writing."
        )
    performance.writeTo(settings.PROMO_PERFORMANCE_TABLE).using("iceberg").createOrReplace()
    reliable = performance.filter(F.col("reliable")).count()
    performance.unpersist()
    return {"promotions": rows, "reliable": reliable, "unreliable": rows - reliable}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Build the promotion performance table.")
    parser.add_argument("--dataset", choices=settings.DATASETS, default="history")
    args = parser.parse_args()

    spark = settings.get_spark("build_promo_performance")
    print("build_promo_performance finished:", run(spark, args.dataset))
    spark.stop()
