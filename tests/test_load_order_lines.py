"""The latest export of an order line decides, even when it fails a check (finding 1)."""

from datetime import UTC, date, datetime
from decimal import Decimal

import load_order_lines
import schemas
from pyspark.sql import functions as F


def at(*parts):
    """A UTC time, the time zone every source uses."""
    return datetime(*parts, tzinfo=UTC)


def make_rows(spark, rows):
    """Order lines with every column the loader uses, from (order_id, line_no, exported_at, reason) tuples."""
    data = [
        {
            "order_id": order_id,
            "line_no": line_no,
            "customer_id": 1,
            "product_id": 7,
            "quantity": 1,
            "unit_price_ghs": Decimal("10.00"),
            "discount_ghs": Decimal("0.00"),
            "promo_code": None,
            "order_ts": at(2025, 11, 3, 10),
            "channel": "web",
            "city": "Accra",
            "status": "delivered",
            "exported_at": exported_at,
            "export_date": date(2025, 12, 1),
            "record_month": "2025-11",
            "record": f"{order_id}-{line_no}-{exported_at}",
            "reason": reason,
        }
        for order_id, line_no, exported_at, reason in rows
    ]
    schema = (
        "order_id string, line_no int, customer_id long, product_id int, quantity int, "
        "unit_price_ghs decimal(12,2), discount_ghs decimal(12,2), promo_code string, order_ts timestamp, "
        "channel string, city string, status string, exported_at timestamp, export_date date, "
        "record_month string, record string, reason string"
    )
    return spark.createDataFrame(data, schema)


def test_latest_export_is_kept_and_older_is_superseded(spark):
    rows = make_rows(spark, [("O1", 1, at(2025, 12, 1), None), ("O1", 1, at(2026, 1, 5), None)])
    clean, rejected = load_order_lines.split_latest(rows)
    assert clean.count() == 1
    assert clean.first()["exported_at"].date() == date(2026, 1, 5)
    assert [r["reason"] for r in rejected.collect()] == [schemas.REASON_SUPERSEDED_EXPORT]


def test_failing_latest_export_is_not_replaced_by_an_older_one(spark):
    rows = make_rows(
        spark, [("O2", 1, at(2025, 12, 1), None), ("O2", 1, at(2026, 1, 5), schemas.REASON_UNKNOWN_STATUS)]
    )
    clean, rejected = load_order_lines.split_latest(rows)
    assert clean.count() == 0
    assert sorted(r["reason"] for r in rejected.collect()) == [
        schemas.REASON_SUPERSEDED_EXPORT,
        schemas.REASON_UNKNOWN_STATUS,
    ]


def test_rows_without_a_key_are_rejected_with_their_own_reason(spark):
    rows = make_rows(
        spark,
        [
            (None, 1, at(2026, 1, 5), schemas.REASON_MISSING_ORDER_KEY),
            (None, 1, at(2026, 1, 6), schemas.REASON_MISSING_ORDER_KEY),
        ],
    )
    clean, rejected = load_order_lines.split_latest(rows)
    assert clean.count() == 0
    assert rejected.filter(F.col("reason") == schemas.REASON_MISSING_ORDER_KEY).count() == 2


def test_every_row_ends_up_in_exactly_one_place(spark):
    rows = make_rows(
        spark,
        [
            ("O3", 1, at(2025, 12, 1), None),
            ("O3", 1, at(2026, 1, 5), None),
            ("O3", 2, at(2026, 1, 5), schemas.REASON_UNKNOWN_CHANNEL),
            ("O4", 1, at(2026, 1, 5), None),
        ],
    )
    clean, rejected = load_order_lines.split_latest(rows)
    assert clean.count() + rejected.count() == rows.count()
