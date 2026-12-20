"""A source that changes meaning but keeps its schema stops the load stage before it writes (Drill 2)."""

from decimal import Decimal

import load_order_lines
import pytest
import schemas
import tables

LINE = "product_id string, unit_price_ghs decimal(12,2), discount_ghs decimal(12,2), quantity int"


def test_prices_far_from_list_price_or_discounts_over_value_are_out_of_range(spark):
    products = spark.createDataFrame([("P1", Decimal("100.00"))], "product_id string, list_price_ghs decimal(12,2)")
    lines = spark.createDataFrame(
        [
            ("P1", Decimal("100.00"), Decimal("10.00"), 2),  # at list price: fine
            ("P1", Decimal("0.00"), Decimal("0.00"), 1),  # a free gift: fine
            ("P1", Decimal("10000.00"), Decimal("0.00"), 1),  # pesewas read as cedis
            ("P1", Decimal("100.00"), Decimal("250.00"), 2),  # discount larger than the line
        ],
        LINE,
    )
    found = load_order_lines.out_of_range(lines, products).collect()
    assert sorted(row["unit_price_ghs"] for row in found) == [Decimal("100.00"), Decimal("10000.00")]


def test_a_value_the_pipeline_does_not_know_stops_the_stage(spark):
    rejected = spark.createDataFrame(
        [("2025-11", schemas.REASON_UNKNOWN_STATUS, "{}"), ("2025-11", schemas.REASON_SUPERSEDED_EXPORT, "{}")],
        "record_month string, reason string, record string",
    )
    with pytest.raises(ValueError, match="1 order lines carry a value the pipeline does not know"):
        tables.stop_on_unknown_values(rejected, "order lines")


def test_known_rejections_do_not_stop_the_stage(spark):
    rejected = spark.createDataFrame(
        [("2025-11", schemas.REASON_SUPERSEDED_EXPORT, "{}"), ("2025-11", schemas.REASON_BAD_QUANTITY, "{}")],
        "record_month string, reason string, record string",
    )
    tables.stop_on_unknown_values(rejected, "order lines")
