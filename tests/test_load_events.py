"""Event values are made the same on both platforms, and bad events are rejected with a reason (findings 2, 8, 10, 14)."""

from datetime import UTC, datetime
from decimal import Decimal

import load_events

SCHEMA = (
    "event_id string, event_type string, event_ts timestamp, price_ghs double, price_pesewas long, customer_id long"
)


def at(*parts):
    return datetime(*parts, tzinfo=UTC)


def curated(spark, rows):
    frame = load_events.curated_values(spark.createDataFrame(rows, SCHEMA))
    return frame.withColumn("reason", load_events.reject_reason()).collect()


def test_both_platforms_get_the_same_names_prices_and_guests(spark):
    rows = curated(
        spark,
        [
            ("old", "page_view", at(2025, 3, 1, 10), 249.99, None, None),  # old platform: cedis, guest empty
            ("new", "view", at(2025, 8, 1, 10), None, 24999, 0),  # new platform: pesewas, guest 0
            ("cart", "cart_add", at(2025, 3, 1, 10), 10.0, None, 42),
        ],
    )
    by_id = {r["event_id"]: r for r in rows}
    assert by_id["old"]["curated_type"] == by_id["new"]["curated_type"] == "view"
    assert by_id["cart"]["curated_type"] == "add_to_cart"
    assert by_id["old"]["curated_price"] == by_id["new"]["curated_price"] == Decimal("249.99")
    assert by_id["old"]["curated_customer"] is None and by_id["new"]["curated_customer"] is None
    assert by_id["cart"]["curated_customer"] == 42
    assert all(r["reason"] is None for r in rows)


def test_bad_events_are_rejected_with_their_own_reason(spark):
    rows = curated(
        spark,
        [
            (None, "view", at(2025, 3, 1), 1.0, None, 1),
            ("late", "view", at(2026, 10, 1, 0, 5), 1.0, None, 1),
            ("odd", "hover", at(2025, 3, 1), 1.0, None, 1),
            ("free", "view", at(2025, 3, 1), None, None, 1),
            ("search", "search", at(2025, 3, 1), None, None, 1),
        ],
    )
    assert [r["reason"] for r in rows] == [
        "missing event_id",
        "event time missing or outside the history period",
        "unknown event type",
        "price missing on a non-search event, or negative",
        None,
    ]
