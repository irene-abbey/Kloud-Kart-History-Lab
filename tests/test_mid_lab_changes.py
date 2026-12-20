"""The two mid-lab changes: applied in place once, rows replaced by time range, reasons checked."""

from datetime import UTC, datetime
from decimal import Decimal

import reconcile
import schemas
import settings
import tables


class RecordedRows:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


class RecordedTable:
    def __init__(self, columns):
        self.columns = columns


class RecordingSpark:
    """Just enough of a Spark session to see which ALTER statements evolve_tables sends."""

    def __init__(self, order_line_columns, event_partitioning):
        self.order_line_columns = order_line_columns
        self.event_partitioning = event_partitioning
        self.statements = []

    def table(self, name):
        return RecordedTable(self.order_line_columns)

    def sql(self, statement):
        if statement.startswith("DESCRIBE TABLE"):
            return RecordedRows(
                [
                    {"col_name": "event_ts", "data_type": "timestamp"},
                    {"col_name": "Part 0", "data_type": self.event_partitioning},
                ]
            )
        self.statements.append(statement)
        if "ADD COLUMN correction_reason" in statement:
            self.order_line_columns = self.order_line_columns + ["correction_reason"]
        if "REPLACE PARTITION FIELD" in statement:
            self.event_partitioning = "days(event_ts)"
        return RecordedRows([])


def test_evolve_tables_changes_old_tables_once_and_then_nothing():
    spark = RecordingSpark(["order_id", "line_no", "discount_ghs"], "months(event_ts)")
    tables.evolve_tables(spark)
    assert len(spark.statements) == 2
    assert "ADD COLUMN correction_reason" in spark.statements[0]
    assert "REPLACE PARTITION FIELD event_ts_month WITH days(event_ts)" in spark.statements[1]
    tables.evolve_tables(spark)  # a second run finds both changes already made
    assert len(spark.statements) == 2


def test_partition_fields_reads_the_partition_lines_only():
    spark = RecordingSpark([], "days(event_ts)")
    assert tables.partition_fields(spark, settings.EVENTS_TABLE) == ["days(event_ts)"]


def at(*parts):
    return datetime(*parts, tzinfo=UTC)


def test_time_range_covers_one_whole_month_and_nothing_either_side(spark):
    rows = spark.createDataFrame(
        [(at(2025, 10, 31, 23, 59),), (at(2025, 11, 1),), (at(2025, 11, 30, 23, 59),), (at(2025, 12, 1),)],
        "event_ts timestamp",
    )
    kept = rows.filter(tables.time_range("event_ts", "2025-11")).collect()
    assert [r["event_ts"].day for r in kept] == [1, 30]


def test_time_range_without_a_month_is_the_history_period(spark):
    rows = spark.createDataFrame([(at(2024, 9, 30, 23),), (at(2024, 10, 1),), (at(2026, 10, 1),)], "event_ts timestamp")
    assert rows.filter(tables.time_range("event_ts", None)).count() == 1


def order_lines(spark, rows):
    return spark.createDataFrame(
        rows, "order_id string, line_no int, discount_ghs decimal(12,2), correction_reason string"
    )


def applied(spark, rows):
    return spark.createDataFrame(
        rows, "order_id string, line_no int, correct_discount_ghs decimal(12,2), correction_reason string"
    )


def test_a_correction_without_its_reason_on_the_line_is_reported(spark):
    reason = schemas.PROMO_CORRECTION_REASON
    lines = order_lines(spark, [("O1", 1, Decimal("5.00"), reason), ("O2", 1, Decimal("5.00"), None)])
    fixes = applied(spark, [("O1", 1, Decimal("5.00"), reason), ("O2", 1, Decimal("5.00"), reason)])
    assert [r["order_id"] for r in reconcile.corrections_not_in_order_lines(fixes, lines).collect()] == ["O2"]


def test_a_reason_on_a_line_nobody_corrected_is_reported(spark):
    reason = schemas.PROMO_CORRECTION_REASON
    lines = order_lines(spark, [("O1", 1, Decimal("5.00"), reason), ("O3", 1, Decimal("0.00"), reason)])
    fixes = applied(spark, [("O1", 1, Decimal("5.00"), reason)])
    assert [r["order_id"] for r in reconcile.reasons_without_correction(lines, fixes).collect()] == ["O3"]
