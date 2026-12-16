"""Promotions that run at the same time on the same products are flagged on each other."""

from datetime import UTC, datetime

import build_promo_performance as bpp


def at(hour):
    return datetime(2025, 11, 28, hour, tzinfo=UTC)


def test_overlaps_are_found_by_category_and_store_wide_only(spark):
    hours = spark.createDataFrame(
        [
            ("BF", bpp.ALL_PRODUCTS, 0, at(9)),
            ("FS-PH", "Phones and Accessories", 0, at(9)),
            ("FS-GR", "Groceries", 0, at(20)),
            ("FS-PH", "Phones and Accessories", 1, at(20)),  # a baseline week, not the promotion
        ],
        "promo_code string, category string, week int, hour timestamp",
    )
    found = {r["promo_code"]: r["overlaps_with"] for r in bpp.concurrent_promotions(hours).collect()}
    assert found == {"BF": "FS-PH", "FS-PH": "BF"}
