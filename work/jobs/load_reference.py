"""Load the reference data: the product list and the promotion calendar.

Both are small, so each run replaces the whole table. An Iceberg replace is
all or nothing: readers see the old table or the new one, never half of it.
"""

import argparse

import schemas
import settings
import tables
from pyspark.sql import functions as F

# The promotion calendar writes times like 2024-10-07 20:00. They are local
# times, and Ghana's local time is UTC, the session time zone (settings.py).
PROMOTION_TIME_FORMAT = "yyyy-MM-dd HH:mm"


def load_products(spark, base: str) -> int:
    """Check, read and store the product list. Returns the number of products."""
    path = f"{base}/reference/products.parquet"
    version = schemas.match_parquet_version(path, schemas.PRODUCT_VERSIONS)
    products = spark.read.schema(schemas.spark_schema(schemas.PRODUCT_VERSIONS[version])).parquet(path)

    count = products.count()
    if count == 0:
        raise ValueError(f"{path} has no products. Stopped before writing.")
    # The list price is what the order lines' price-range check compares against (load_order_lines).
    missing = products.filter(
        F.col("product_id").isNull() | F.col("category").isNull() | F.col("list_price_ghs").isNull()
    ).count()
    if missing:
        raise ValueError(
            f"{missing} products have no id, no category or no list price in {path}. Stopped before writing."
        )
    duplicates = count - products.select("product_id").distinct().count()
    if duplicates:
        raise ValueError(f"{duplicates} product ids appear more than once in {path}. Stopped before writing.")

    products.writeTo(settings.PRODUCTS_TABLE).using("iceberg").createOrReplace()
    return count


def load_promotions(spark, base: str) -> int:
    """Check, read, type and store the promotion calendar. Returns the number of promotions.

    Runs after load_products: a promotion's category and hero product must exist in the
    product list, or its views and lift would silently come out as zero and empty.
    """
    path = f"{base}/reference/promotions.csv"
    schemas.check_csv_header(path, schemas.PROMOTION_COLUMNS)
    raw = (
        spark.read.option("header", True)
        .option("mode", "FAILFAST")  # stop on any value that doesn't fit its column type
        .schema(schemas.spark_schema(schemas.PROMOTION_COLUMNS))
        .csv(path)
    )

    promotions = (
        raw.withColumn("starts_at", F.try_to_timestamp("starts_at_local", F.lit(PROMOTION_TIME_FORMAT)))
        .withColumn("ends_at", F.try_to_timestamp("ends_at_local", F.lit(PROMOTION_TIME_FORMAT)))
        .drop("starts_at_local", "ends_at_local")
    )

    count = promotions.count()
    if count == 0:
        raise ValueError(f"{path} has no promotions. Stopped before writing.")
    bad_times = promotions.filter(
        F.col("starts_at").isNull() | F.col("ends_at").isNull() | (F.col("ends_at") <= F.col("starts_at"))
    ).count()
    if bad_times:
        raise ValueError(
            f"{bad_times} promotions have a missing or unreadable time, or end before they start. "
            "Stopped before writing."
        )
    duplicates = count - promotions.select("promo_code").distinct().count()
    if duplicates:
        raise ValueError(f"{duplicates} promo codes appear more than once in {path}. Stopped before writing.")
    products = spark.table(settings.PRODUCTS_TABLE)
    categories = [row["category"] for row in products.select("category").distinct().collect()]
    unknown_hero = promotions.join(
        products.select(F.col("product_id").alias("hero_product_id")), "hero_product_id", "left_anti"
    )
    problems = {
        "have no promo code": promotions.filter(F.col("promo_code").isNull()).count(),
        "have a discount_pct missing or outside 1 to 100": promotions.filter(
            F.col("discount_pct").isNull() | ~F.col("discount_pct").between(1, 100)
        ).count(),
        "have a category that is not in the product list": promotions.filter(
            ~F.col("category").isin(categories + [schemas.ALL_PRODUCTS]) | F.col("category").isNull()
        ).count(),
        "have a hero product that is not in the product list": unknown_hero.filter(
            F.col("hero_product_id").isNotNull()
        ).count(),
    }
    found = [f"{n} promotions {what}" for what, n in problems.items() if n]
    if found:
        raise ValueError(f"{'; '.join(found)} in {path}. Stopped before writing.")

    promotions.writeTo(settings.PROMOTIONS_TABLE).using("iceberg").createOrReplace()
    return count


def run(spark, dataset: str) -> dict:
    """Load both reference tables. Returns the row count of each."""
    base = settings.source_path(dataset)
    return {
        "products": load_products(spark, base),
        "promotions": load_promotions(spark, base),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Load products and promotions into the lake.")
    parser.add_argument("--dataset", choices=settings.DATASETS, default="history")
    args = parser.parse_args()

    with (
        settings.holding_run_lock(f"load_reference on {args.dataset}"),
        settings.spark_session("load_reference") as spark,
    ):
        tables.ensure_tables(spark)
        counts = run(spark, args.dataset)
        print("load_reference finished:", counts)
