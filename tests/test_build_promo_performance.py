"""Overlapping promotions are flagged on each other, and the reseller is kept out of the measures."""

from datetime import UTC, datetime
from decimal import Decimal

import build_promo_performance as bpp
import schemas

RESELLER = schemas.RESELLER_CUSTOMER_IDS[0]


def at(hour):
    return datetime(2025, 11, 28, hour, tzinfo=UTC)


def test_overlaps_are_found_by_category_and_store_wide_only(spark):
    hours = spark.createDataFrame(
        [
            ("BF", schemas.ALL_PRODUCTS, 0, at(9)),
            ("FS-PH", "Phones and Accessories", 0, at(9)),
            ("FS-GR", "Groceries", 0, at(20)),
            ("FS-PH", "Phones and Accessories", 1, at(20)),  # a baseline week, not the promotion
        ],
        "promo_code string, category string, week int, hour timestamp",
    )
    found = {r["promo_code"]: r["overlaps_with"] for r in bpp.concurrent_promotions(hours).collect()}
    assert found == {"BF": "FS-PH", "FS-PH": "BF"}


def test_reseller_orders_are_reported_apart_from_the_promotion_measures(spark):
    start = datetime(2025, 11, 20, 18, tzinfo=UTC)
    promotions = spark.createDataFrame(
        [("FS-NOV", "November sale", "Phones", 20, start, start.replace(hour=20))],
        "promo_code string, promo_name string, category string, discount_pct int, "
        "starts_at timestamp, ends_at timestamp",
    )
    products = spark.createDataFrame([(1, "Phones")], "product_id int, category string")
    sale = start.replace(minute=30)
    events = spark.createDataFrame(
        [("p-1", 1, "purchase", sale, "retail"), ("p-2", 1, "purchase", sale, "bulk")],
        "event_id string, product_id int, event_type string, event_ts timestamp, order_id string",
    )
    lines = spark.createDataFrame(
        [
            ("retail", 1, 7, 1, 2, Decimal("100.00"), Decimal("10.00"), sale, "delivered"),
            (
                "bulk",
                1,
                schemas.RESELLER_CUSTOMER_IDS[0],
                1,
                150,
                Decimal("100.00"),
                Decimal("0.00"),
                sale,
                "delivered",
            ),
            ("guest", 1, None, 1, 1, Decimal("50.00"), Decimal("0.00"), sale, "delivered"),
        ],
        "order_id string, line_no int, customer_id long, product_id int, quantity int, "
        "unit_price_ghs decimal(12,2), discount_ghs decimal(12,2), order_ts timestamp, status string",
    )
    row = bpp.build(lines, events, products, promotions).first()
    # The retail order and the guest order count; the reseller's 150 units do not.
    assert (row["orders"], row["revenue_ghs"]) == (2, Decimal("240.00"))
    assert (row["reseller_orders"], row["reseller_revenue_ghs"]) == (1, Decimal("15000.00"))


def test_a_promotion_with_most_revenue_still_pending_is_marked_unreliable(spark):
    rows = spark.createDataFrame(
        [
            ("settled", 4, 500, 100.0, 9_000.0, 1_000.0),
            ("mostly_pending", 4, 500, 100.0, 2_800.0, 7_600.0),  # Black Friday 2024's shape
            ("few_orders", 4, 10, 100.0, 9_000.0, 0.0),
        ],
        "promo_code string, baseline_weeks int, orders int, baseline_orders double, "
        "revenue_ghs double, pending_revenue_ghs double",
    )
    notes = {
        r["promo_code"]: r["note"] for r in rows.select("promo_code", bpp.reliability_note().alias("note")).collect()
    }
    assert notes["settled"] is None
    assert "pending" in notes["mostly_pending"]
    assert notes["few_orders"] == f"fewer than {bpp.MIN_ORDERS} orders in the promotion"
