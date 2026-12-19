"""Which of Finance's corrections are applied and which are rejected, with the reason."""

from decimal import Decimal

import apply_corrections


def reasons(spark, rows):
    schema = (
        "order_id string, line_no int, correct_discount_ghs decimal(12,2), reason string, "
        "line_found boolean, promo_code string, quantity int, unit_price_ghs decimal(12,2)"
    )
    frame = spark.createDataFrame(rows, schema)
    return [r["why"] for r in frame.select(apply_corrections.reject_reason().alias("why")).collect()]


PROMO = apply_corrections.PROMO_CORRECTION_REASON


def test_a_valid_promotion_correction_passes(spark):
    assert reasons(spark, [("O1", 1, Decimal("5.00"), PROMO, True, "FS1", 2, Decimal("10.00"))]) == [None]


def test_corrections_that_cannot_be_applied_are_rejected(spark):
    rows = [
        ("O1", 1, Decimal("-1.00"), PROMO, True, "FS1", 2, Decimal("10.00")),
        ("O1", 1, Decimal("5.00"), PROMO, None, None, None, None),
        ("O1", 1, Decimal("5.00"), "refund", True, "FS1", 2, Decimal("10.00")),
        ("O1", 1, Decimal("5.00"), PROMO, True, None, 2, Decimal("10.00")),
        ("O1", 1, Decimal("25.00"), PROMO, True, "FS1", 2, Decimal("10.00")),
    ]
    assert reasons(spark, rows) == [
        "negative correct discount",
        "order line not found in the orders",
        "not a promotion discount correction; listed for Finance, not applied",
        "order line has no promotion code",
        "correct discount is larger than the line's value",
    ]
