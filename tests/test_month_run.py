"""A one-month run rebuilds only the promotions the month can change, with the same numbers as a full build."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import build_promo_performance as bpp
import settings


def promotions(spark):
    return spark.createDataFrame(
        [
            (
                "FS-NOV",
                "November sale",
                "Phones",
                20,
                datetime(2025, 11, 20, 18, tzinfo=UTC),
                datetime(2025, 11, 20, 20, tzinfo=UTC),
            ),
            (
                "FS-DEC",
                "December sale",
                "Phones",
                20,
                datetime(2025, 12, 18, 18, tzinfo=UTC),
                datetime(2025, 12, 18, 20, tzinfo=UTC),
            ),
            (
                "FS-MAR",
                "March sale",
                "Groceries",
                10,
                datetime(2026, 3, 5, 18, tzinfo=UTC),
                datetime(2026, 3, 5, 20, tzinfo=UTC),
            ),
        ],
        "promo_code string, promo_name string, category string, discount_pct int, "
        "starts_at timestamp, ends_at timestamp",
    )


def test_month_bounds_cross_the_year():
    assert settings.month_bounds("2025-11") == ("2025-11-01", "2025-12-01")
    assert settings.month_bounds("2025-12") == ("2025-12-01", "2026-01-01")


def test_only_promotions_whose_hours_or_baseline_touch_the_month(spark):
    # FS-DEC's baseline weeks reach back into November; FS-MAR is months away.
    assert bpp.promotions_touching(promotions(spark), "2025-11") == ["FS-DEC", "FS-NOV"]
    assert bpp.promotions_touching(promotions(spark), "2026-03") == ["FS-MAR"]


def test_a_rebuilt_promotion_matches_the_full_build(spark):
    products = spark.createDataFrame([(1, "Phones"), (2, "Groceries")], "product_id int, category string")
    events, lines = [], []
    # One view and one purchase in the sale hour and in each of the 4 weeks before it,
    # with the order stamped 40 minutes after the purchase.
    for code, product, start in (
        ("NOV", 1, datetime(2025, 11, 20, 18, 30, tzinfo=UTC)),
        ("MAR", 2, datetime(2026, 3, 5, 18, 30, tzinfo=UTC)),
    ):
        for week in range(5):
            ts = start - timedelta(weeks=week)
            order = f"{code}-{week}"
            events.append((f"v-{order}", product, "view", ts, None))
            events.append((f"p-{order}", product, "purchase", ts, order))
            lines.append(
                (order, 1, 7, product, 2, Decimal("100.00"), Decimal("10.00"), ts + timedelta(minutes=40), "delivered")
            )
    events_df = spark.createDataFrame(
        events, "event_id string, product_id int, event_type string, event_ts timestamp, order_id string"
    )
    lines_df = spark.createDataFrame(
        lines,
        "order_id string, line_no int, customer_id long, product_id int, quantity int, unit_price_ghs decimal(12,2), "
        "discount_ghs decimal(12,2), order_ts timestamp, status string",
    )

    full = bpp.build(lines_df, events_df, products, promotions(spark))
    alone = bpp.build(lines_df, events_df, products, promotions(spark), ["FS-NOV"])
    expected = [row.asDict() for row in full.filter("promo_code = 'FS-NOV'").collect()]
    assert [row.asDict() for row in alone.collect()] == expected
    assert expected[0]["orders"] == 1 and expected[0]["baseline_weeks"] == 4
