"""Build promo_performance: one row per promotion, its results, and its lift over comparable ordinary hours.

Decisions (each recorded in an ADR):
- A sale belongs to the hour of its purchase event, not its order time, because orders are
  stamped up to an hour after the purchase (data_findings.md, finding 5). An order with no
  purchase event falls back to its order time.
- Revenue counts delivered lines only. Pending lines are shown separately as
  pending_revenue_ghs (finding 6); cancelled and returned lines count as neither.
  orders counts orders with a delivered or pending line, so lift_orders measures
  demand and lift_revenue measures delivered value: the two describe different
  groups of orders on purpose (ADR-001).
- Lift is worked out for each step of the funnel against the baseline: views, cart adds,
  purchases, orders and revenue.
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

A one-month run (--month) rebuilds only the promotions whose own hours or baseline hours
fall within a day of that month, because no other promotion's numbers can change, and
reads only the events and order lines around their hours. The other rows stay as they are.
"""

import argparse

import schemas
import settings
import tables
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

BASELINE_WEEKS = 4
# Days with almost no activity, never used as ordinary days (finding 9).
EXCLUDED_DAYS = ["2025-07-12", "2025-07-13"]
# Below these, a lift is too noisy to act on: one order more or less moves it by several percent.
MIN_ORDERS = 30
MIN_BASELINE_WEEKS = 2
# Above this share of its counted revenue still pending, a promotion's delivered result says more
# about when the month was exported than about the promotion (finding 6, ADR-001).
MAX_PENDING_SHARE = 0.5

VIEW = schemas.EVENT_TYPE_NAMES["page_view"]
CART_ADD = schemas.EVENT_TYPE_NAMES["cart_add"]
PURCHASE = schemas.EVENT_TYPE_NAMES["purchase"]
MEASURES = ["views", "cart_adds", "purchases", "orders", "revenue_ghs", "pending_revenue_ghs", "discount_ghs"]
# The reseller account (schemas.RESELLER_CUSTOMER_IDS) is left out of the measures above, so one
# bulk order cannot make a promotion look like a success, and reported on its own in the
# promotion's window.
RESELLER_MEASURES = ["reseller_orders", "reseller_revenue_ghs"]
# Orders are stamped up to about an hour after their purchase event (finding 5). A one-month
# run reads a day either side of the hours it needs, so every order meets its purchase event.
MARGIN_DAYS = 1
# Promotion totals can pass the 10 billion that order line money (12, 2) holds.
REPORT_MONEY = "decimal(14, 2)"


def with_all_products(hourly: DataFrame, sums: list) -> DataFrame:
    """Add rows for the whole store (category ALL) next to the per-category rows."""
    whole_store = (
        hourly.groupBy("hour")
        .agg(*[F.sum(c).alias(c) for c in sums])
        .withColumn("category", F.lit(schemas.ALL_PRODUCTS))
    )
    return hourly.unionByName(whole_store)


def hourly_orders(order_lines: DataFrame, events: DataFrame, products: DataFrame) -> DataFrame:
    """Orders, revenue, pending revenue and discounts per hour of purchase and category,
    without the reseller, plus the reseller's own orders and delivered revenue."""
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
        # Guests have no customer id; they are ordinary shoppers, so a missing id is not the reseller.
        .withColumn("reseller", F.coalesce(F.col("customer_id").isin(schemas.RESELLER_CUSTOMER_IDS), F.lit(False)))
        .withColumn("delivered", F.col("status") == schemas.DELIVERED)
        .withColumn("pending", F.col("status") == schemas.PENDING)
    )
    # retail_*: everyone except the reseller, whose lines are summed on their own below.
    retail_delivered = F.col("delivered") & ~F.col("reseller")
    retail_pending = F.col("pending") & ~F.col("reseller")
    counted = F.col("delivered") | F.col("pending")

    def per_hour(keys):
        return lines.groupBy(*keys).agg(
            F.countDistinct(F.when(counted & ~F.col("reseller"), F.col("order_id"))).alias("orders"),
            F.sum(F.when(retail_delivered, line_value).otherwise(0)).alias("revenue_ghs"),
            F.sum(F.when(retail_pending, line_value).otherwise(0)).alias("pending_revenue_ghs"),
            F.sum(F.when(retail_delivered, F.col("discount_ghs")).otherwise(0)).alias("discount_ghs"),
            F.countDistinct(F.when(counted & F.col("reseller"), F.col("order_id"))).alias("reseller_orders"),
            F.sum(F.when(F.col("delivered") & F.col("reseller"), line_value).otherwise(0)).alias(
                "reseller_revenue_ghs"
            ),
        )

    # Orders are counted separately for the whole store: an order with lines in two
    # categories is one order, not two, so the categories can't simply be added up.
    return per_hour(["hour", "category"]).unionByName(
        per_hour(["hour"]).withColumn("category", F.lit(schemas.ALL_PRODUCTS))
    )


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
        | (F.col("other_category") == schemas.ALL_PRODUCTS)
        | (F.col("category") == schemas.ALL_PRODUCTS)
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
        | (F.col("other_category") == schemas.ALL_PRODUCTS)
        | (F.col("category") == schemas.ALL_PRODUCTS)
    )
    return (
        own.join(other, "hour")
        .filter(same_products & (F.col("other_code") != F.col("promo_code")))
        .groupBy("promo_code")
        .agg(F.concat_ws(", ", F.array_sort(F.collect_set("other_code"))).alias("overlaps_with"))
    )


def promotions_touching(promotions: DataFrame, month: str) -> list:
    """The promotions whose own hours or baseline hours fall within MARGIN_DAYS of a month.

    Only these can change when that month is reloaded: every other promotion's hours
    are all further than a day from it.
    """
    start, end = settings.month_bounds(month)
    margin = F.expr(f"INTERVAL {MARGIN_DAYS} DAY")
    near = (F.col("hour") >= F.lit(start).cast("timestamp") - margin) & (
        F.col("hour") < F.lit(end).cast("timestamp") + margin
    )
    rows = window_hours(promotions).filter(near).select("promo_code").distinct().collect()
    return sorted(row["promo_code"] for row in rows)


def reliability_note() -> Column:
    """Why a promotion's result is not reliable, or null when it is."""
    counted = F.col("revenue_ghs") + F.col("pending_revenue_ghs")
    problems = F.concat_ws(
        "; ",
        F.when(
            F.col("baseline_weeks") < MIN_BASELINE_WEEKS,
            F.lit(f"fewer than {MIN_BASELINE_WEEKS} usable baseline weeks"),
        ),
        F.when(F.col("orders") < MIN_ORDERS, F.lit(f"fewer than {MIN_ORDERS} orders in the promotion")),
        F.when(
            F.col("baseline_orders") < MIN_ORDERS, F.lit(f"fewer than {MIN_ORDERS} orders in an average baseline week")
        ),
        F.when(
            F.col("pending_revenue_ghs") > MAX_PENDING_SHARE * counted,
            F.lit(f"over {MAX_PENDING_SHARE:.0%} of its revenue still pending when the month was exported"),
        ),
    )
    return F.when(problems != "", problems)


def build(
    order_lines: DataFrame,
    events: DataFrame,
    products: DataFrame,
    promotions: DataFrame,
    codes: list | None = None,
) -> DataFrame:
    """Return one row per promotion with its results, its baseline and its lift.

    With codes, only those promotions are built, and only the events and order lines
    from a day before their first hour to a day after their last are read.
    """
    misaligned = promotions.filter(
        (F.date_trunc("hour", "starts_at") != F.col("starts_at"))
        | (F.date_trunc("hour", "ends_at") != F.col("ends_at"))
    ).count()
    if misaligned:
        raise ValueError(f"{misaligned} promotions don't start and end on the hour; hourly sums would be wrong.")

    all_hours = window_hours(promotions)
    hours, built = all_hours, promotions
    if codes is not None:
        hours = all_hours.filter(F.col("promo_code").isin(codes))
        first, last = hours.agg(F.min("hour"), F.max("hour")).first()
        margin = F.expr(f"INTERVAL {MARGIN_DAYS} DAY")
        read_from = F.lit(first) - margin
        read_until = F.lit(last) + F.expr("INTERVAL 1 HOUR") + margin
        events = events.filter((F.col("event_ts") >= read_from) & (F.col("event_ts") < read_until))
        order_lines = order_lines.filter((F.col("order_ts") >= read_from) & (F.col("order_ts") < read_until))
        built = promotions.filter(F.col("promo_code").isin(codes))

    hourly = (
        hourly_events(events, products)
        .join(hourly_orders(order_lines, events, products), ["hour", "category"], "full")
        .fillna(0, subset=MEASURES + RESELLER_MEASURES)
    )
    per_week = (
        hours.join(hourly, ["hour", "category"], "left")
        .groupBy("promo_code", "week")
        .agg(*[F.coalesce(F.sum(m), F.lit(0)).alias(m) for m in MEASURES + RESELLER_MEASURES])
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

    return (
        built.select("promo_code", "promo_name", "category", "discount_pct", "starts_at", "ends_at")
        .join(promo, "promo_code", "left")
        .join(baseline, "promo_code", "left")
        # Overlaps come from every promotion's hours, so a promotion rebuilt alone still
        # lists the ones it shares hours with.
        .join(concurrent_promotions(all_hours), "promo_code", "left")
        .fillna(0, subset=["baseline_weeks"])
        .withColumn("view_to_purchase", F.when(F.col("views") > 0, F.round(F.col("purchases") / F.col("views"), 4)))
        .withColumn("lift_views", lift("views"))
        .withColumn("lift_cart_adds", lift("cart_adds"))
        .withColumn("lift_purchases", lift("purchases"))
        .withColumn("lift_orders", lift("orders"))
        .withColumn("lift_revenue", lift("revenue_ghs"))
        .withColumn("reliability_note", reliability_note())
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
            F.col("revenue_ghs").cast(REPORT_MONEY).alias("revenue_ghs"),
            F.col("pending_revenue_ghs").cast(REPORT_MONEY).alias("pending_revenue_ghs"),
            F.col("discount_ghs").cast(REPORT_MONEY).alias("discount_ghs"),
            "reseller_orders",
            F.col("reseller_revenue_ghs").cast(REPORT_MONEY).alias("reseller_revenue_ghs"),
            "baseline_weeks",
            F.round("baseline_views", 1).alias("baseline_views"),
            F.round("baseline_cart_adds", 1).alias("baseline_cart_adds"),
            F.round("baseline_purchases", 1).alias("baseline_purchases"),
            F.round("baseline_orders", 1).alias("baseline_orders"),
            F.col("baseline_revenue_ghs").cast(REPORT_MONEY).alias("baseline_revenue_ghs"),
            F.col("baseline_pending_revenue_ghs").cast(REPORT_MONEY).alias("baseline_pending_revenue_ghs"),
            "lift_views",
            "lift_cart_adds",
            "lift_purchases",
            "lift_orders",
            "lift_revenue",
            "reliable",
            "reliability_note",
            "overlaps_with",
        )
        .orderBy("starts_at")
    )


def run(spark, dataset: str, month: str | None = None) -> dict:
    """Rebuild promo_performance from the curated tables: every promotion, or for a
    one-month run only the promotions that month can change. Returns the counts for the run log."""
    settings.source_path(dataset)  # stops early on an unknown dataset
    promotions = spark.table(settings.PROMOTIONS_TABLE)
    expected = promotions.count()
    # A month run needs the table from an earlier full run; without one it builds everything.
    codes = None
    if month and spark.catalog.tableExists(settings.PROMO_PERFORMANCE_TABLE):
        codes = promotions_touching(promotions, settings.check_month(month))
        if not codes:
            return {"promotions_rebuilt": 0, "reliable": 0, "unreliable": 0}
        expected = len(codes)

    performance = build(
        spark.table(settings.ORDER_LINES_TABLE),
        spark.table(settings.EVENTS_TABLE),
        spark.table(settings.PRODUCTS_TABLE),
        promotions,
        codes,
    ).persist()
    rows = performance.count()
    if rows != expected:
        raise ValueError(f"promo_performance has {rows} rows for {expected} promotions. Stopped before writing.")

    if codes is None:
        performance.writeTo(settings.PROMO_PERFORMANCE_TABLE).using("iceberg").createOrReplace()
    else:
        # One commit: the rebuilt rows replace their old versions, the rest stay.
        # The rows are rebuilt from plain values first: Iceberg adds a pruning query
        # built from the MERGE source, and Spark 4.1 cannot plan that query when the
        # source still reads the promotions table (INTERNAL_ERROR, no plan for
        # TableReference). A month touches a handful of promotions, so this is small.
        rebuilt = spark.createDataFrame(performance.collect(), performance.schema)
        rebuilt.createOrReplaceTempView("rebuilt_promotions")
        spark.sql(f"""
            MERGE INTO {settings.PROMO_PERFORMANCE_TABLE} AS old
            USING rebuilt_promotions AS new
            ON old.promo_code = new.promo_code
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        total = spark.table(settings.PROMO_PERFORMANCE_TABLE).count()
        if total != promotions.count():
            raise ValueError(f"promo_performance has {total} rows for {promotions.count()} promotions after the merge.")
    reliable = performance.filter(F.col("reliable")).count()
    performance.unpersist()
    # A month run rebuilds only some promotions, so its count gets its own name in the run log.
    count_name = "promotions" if codes is None else "promotions_rebuilt"
    return {count_name: rows, "reliable": reliable, "unreliable": rows - reliable}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Build the promotion performance table.")
    parser.add_argument("--dataset", choices=settings.DATASETS, default="history")
    parser.add_argument("--month", help="Rebuild only the promotions this month can change, for example 2025-11.")
    args = parser.parse_args()

    with (
        settings.holding_run_lock(f"build_promo_performance on {args.dataset}"),
        settings.spark_session("build_promo_performance") as spark,
    ):
        tables.ensure_tables(spark)
        print("build_promo_performance finished:", run(spark, args.dataset, args.month))
