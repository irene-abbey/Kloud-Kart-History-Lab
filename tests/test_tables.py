"""Every load stage hands rejected rows to replace_rejected in one shape."""

import schemas
import tables


def test_rejected_rows_combines_parts_into_the_shared_columns(spark):
    failed = spark.createDataFrame(
        [("2025-11", schemas.REASON_UNKNOWN_STATUS, "{}", "Finance's own reason")],
        "record_month string, reason_rejected string, record string, reason string",
    )
    copies = spark.createDataFrame(
        [("2025-12", schemas.REASON_COPY_OF_CORRECTION, "{}", "x")],
        "record_month string, reason_rejected string, record string, other string",
    )
    rejected = tables.rejected_rows(failed, copies, reason_column="reason_rejected")
    assert tuple(rejected.columns) == tables.REJECTED_COLUMNS
    assert sorted(r["reason"] for r in rejected.collect()) == [
        schemas.REASON_COPY_OF_CORRECTION,
        schemas.REASON_UNKNOWN_STATUS,
    ]


def test_a_source_column_called_reason_never_replaces_the_reject_reason(spark):
    rows = spark.createDataFrame(
        [("2025-11", schemas.REASON_LINE_NOT_FOUND, "{}", "refund")],
        "record_month string, reason_rejected string, record string, reason string",
    )
    rejected = tables.rejected_rows(rows, reason_column="reason_rejected")
    assert [r["reason"] for r in rejected.collect()] == [schemas.REASON_LINE_NOT_FOUND]
