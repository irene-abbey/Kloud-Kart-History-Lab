"""Events from both platforms are made the same, bad ones are rejected with a reason,
and repeats are kept once (findings 2, 3, 8, 10, 14)."""

from datetime import UTC, date, datetime
from decimal import Decimal

import load_events
import schemas

SCHEMA = (
    "event_id string, event_type string, event_ts timestamp, price_ghs double, price_pesewas long, "
    "customer_id long, product_id long"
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
            ("old", "page_view", at(2025, 3, 1, 10), 249.99, None, None, 7),  # old platform: cedis, guest empty
            ("new", "view", at(2025, 8, 1, 10), None, 24999, 0, 7),  # new platform: pesewas, guest 0
            ("cart", "cart_add", at(2025, 3, 1, 10), 10.0, None, 42, 7),
            ("half", "view", at(2025, 3, 1, 10), 2.675, None, 42, 7),  # a half: rounds up
            ("below", "view", at(2025, 3, 1, 10), 2.67499999, None, 42, 7),  # just below a half: rounds down
        ],
    )
    by_id = {r["event_id"]: r for r in rows}
    assert by_id["old"]["curated_type"] == by_id["new"]["curated_type"] == "view"
    assert by_id["cart"]["curated_type"] == "add_to_cart"
    assert by_id["old"]["curated_price"] == by_id["new"]["curated_price"] == Decimal("249.99")
    assert by_id["old"]["curated_customer"] is None and by_id["new"]["curated_customer"] is None
    assert by_id["cart"]["curated_customer"] == 42
    assert by_id["half"]["curated_price"] == Decimal("2.68")
    assert by_id["below"]["curated_price"] == Decimal("2.67")  # rounded once, not first to 4 places
    assert all(r["reason"] is None for r in rows)


def test_bad_events_are_rejected_with_their_own_reason(spark):
    rows = curated(
        spark,
        [
            (None, "view", at(2025, 3, 1), 1.0, None, 1, 7),
            ("late", "view", at(2026, 10, 1, 0, 5), 1.0, None, 1, 7),
            ("odd", "hover", at(2025, 3, 1), 1.0, None, 1, 7),
            ("free", "view", at(2025, 3, 1), None, None, 1, 7),
            ("search", "search", at(2025, 3, 1), None, None, 1, None),
            ("noproduct", "view", at(2025, 3, 1), 1.0, None, 1, None),
        ],
    )
    assert [r["reason"] for r in rows] == [
        schemas.REASON_MISSING_EVENT_ID,
        schemas.REASON_EVENT_TIME_OUTSIDE_HISTORY,
        schemas.REASON_UNKNOWN_EVENT_TYPE,
        schemas.REASON_BAD_EVENT_PRICE,
        None,
        schemas.REASON_MISSING_PRODUCT,
    ]


def test_the_first_delivery_of_a_repeated_event_is_kept_and_later_copies_are_superseded(spark):
    rows = [
        ("e1", date(2026, 2, 16), "part-00001-resend.parquet", "2026-02"),  # re-sent copy
        ("e1", date(2026, 2, 10), "part-00007.parquet", "2026-02"),  # first delivery
        ("e1", date(2026, 2, 16), "part-00000-resend.parquet", "2026-02"),  # another re-sent copy
        ("e2", date(2026, 2, 11), "part-00003.parquet", "2026-02"),  # never repeated
    ]
    passed = spark.createDataFrame(rows, "event_id string, folder_date date, source_file string, record_month string")
    repeated = spark.createDataFrame([("e1", True)], "event_id string, repeated boolean")
    kept, superseded = load_events.keep_first_delivery(passed, repeated)
    assert sorted((r["event_id"], r["source_file"]) for r in kept.collect()) == [
        ("e1", "part-00007.parquet"),
        ("e2", "part-00003.parquet"),
    ]
    assert sorted(r["source_file"] for r in superseded.collect()) == [
        "part-00000-resend.parquet",
        "part-00001-resend.parquet",
    ]
    assert {r["reason"] for r in superseded.collect()} == {schemas.REASON_REPEATED_EVENT}
