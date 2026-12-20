"""Definitions of the tables that jobs append to or partly replace, and the shared
way of recording rejected rows.

order_lines, events, rejected_rows and run_log are created here, with their columns,
types and partitioning, so their shape is written in one place; jobs call
ensure_tables() before writing. Tables made before the mid-lab requirement changes
are brought to the same shape in place by evolve_tables(), without rewriting any
data. products, promotions, promo_performance and applied_corrections are rebuilt
whole on every run (createOrReplace), so their shape is the select in the job that
builds them.
"""

import schemas
import settings
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Order lines, split into one folder per month of order_ts, so a single month can
# be rewritten without touching the others. correction_reason says why Finance
# corrected a line (mid-lab change); it is empty on every line that was not corrected.
ORDER_LINES_DDL = f"""
CREATE TABLE IF NOT EXISTS {settings.ORDER_LINES_TABLE} (
    order_id        STRING,
    line_no         INT,
    customer_id     BIGINT,
    product_id      INT,
    quantity        INT,
    unit_price_ghs  DECIMAL(12, 2),
    discount_ghs    DECIMAL(12, 2),
    promo_code      STRING,
    order_ts        TIMESTAMP,
    channel         STRING,
    city            STRING,
    status          STRING,
    exported_at     TIMESTAMP,
    export_date     DATE,
    correction_reason STRING
)
USING iceberg
PARTITIONED BY (months(order_ts))
"""

# Clickstream events from both storefront platforms, with one set of event names,
# prices in cedis and guests marked the same way. Split by day of event_ts, because
# Adwoa's questions look at recent days (mid-lab change; ADR-003).
EVENTS_DDL = f"""
CREATE TABLE IF NOT EXISTS {settings.EVENTS_TABLE} (
    event_id     STRING,
    session_id   STRING,
    customer_id  BIGINT,
    product_id   INT,
    event_type   STRING,
    event_ts     TIMESTAMP,
    price_ghs    DECIMAL(12, 2),
    device       STRING,
    city         STRING,
    referrer     STRING,
    order_id     STRING,
    platform     STRING,
    app_version  STRING
)
USING iceberg
PARTITIONED BY (days(event_ts))
"""

# Every raw row a job leaves out, with the reason, so raw = curated + rejected.
# record holds the original row as JSON; record_month is the month of the row's
# own date, or 'unknown' when the date itself is missing. Split by source and month,
# so replacing one source's rows (or one month of them) is a single atomic commit.
REJECTED_ROWS_DDL = f"""
CREATE TABLE IF NOT EXISTS {settings.REJECTED_ROWS_TABLE} (
    source        STRING,
    record_month  STRING,
    reason        STRING,
    record        STRING,
    rejected_at   TIMESTAMP
)
USING iceberg
PARTITIONED BY (source, record_month)
"""

# One row per stage per pipeline run: what ran, on what, how long it took, its row
# counts, and the error if it failed. Written by run_pipeline.py after each stage.
RUN_LOG_DDL = f"""
CREATE TABLE IF NOT EXISTS {settings.RUN_LOG_TABLE} (
    run_id       STRING,
    stage_no     INT,
    stage        STRING,
    dataset      STRING,
    month        STRING,
    status       STRING,
    started_at   TIMESTAMP,
    finished_at  TIMESTAMP,
    seconds      DOUBLE,
    counts       MAP<STRING, BIGINT>,
    error        STRING
)
USING iceberg
"""

TABLE_DDLS = [ORDER_LINES_DDL, EVENTS_DDL, REJECTED_ROWS_DDL, RUN_LOG_DDL]


def ensure_tables(spark) -> None:
    """Create the namespace and any curated table that doesn't exist yet, and bring older ones to the current shape."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {settings.NAMESPACE}")
    for ddl in TABLE_DDLS:
        spark.sql(ddl)
    evolve_tables(spark)


def partition_fields(spark, table: str) -> list:
    """The table's current partition transforms, for example ['days(event_ts)']."""
    rows = spark.sql(f"DESCRIBE TABLE {table}").collect()
    return [row["data_type"] for row in rows if (row["col_name"] or "").startswith("Part ")]


def evolve_tables(spark) -> None:
    """Apply the mid-lab requirement changes to tables made before them, in place.

    Both are metadata changes: no data file is rewritten, and every earlier snapshot stays
    readable. Rows written before keep their old layout until a run rewrites their month.
    - order_lines gains correction_reason (Finance: every corrected line says why).
    - events changes from month to day partitions (Adwoa: questions by day).
    Running it again changes nothing.
    """
    if "correction_reason" not in spark.table(settings.ORDER_LINES_TABLE).columns:
        spark.sql(
            f"ALTER TABLE {settings.ORDER_LINES_TABLE} ADD COLUMN correction_reason STRING "
            "COMMENT 'Why Finance corrected this line; empty if it was not corrected'"
        )
        print(f"{settings.ORDER_LINES_TABLE}: added column correction_reason (no data rewritten).")
    if "months(event_ts)" in partition_fields(spark, settings.EVENTS_TABLE):
        spark.sql(f"ALTER TABLE {settings.EVENTS_TABLE} REPLACE PARTITION FIELD event_ts_month WITH days(event_ts)")
        print(f"{settings.EVENTS_TABLE}: new data is split by day instead of month (no data rewritten).")


def time_range(column: str, month: str | None) -> Column:
    """The rows a run replaces: one month, or the whole history period.

    Overwriting by a time range, not by partition, replaces the same rows whichever
    partitioning each file was written with (month before the mid-lab change, day after).
    """
    start, end = settings.month_bounds(month) if month else (settings.HISTORY_START, settings.HISTORY_END)
    return (F.col(column) >= F.lit(start).cast("timestamp")) & (F.col(column) < F.lit(end).cast("timestamp"))


# The columns every job hands to replace_rejected, in this order.
REJECTED_COLUMNS = ("record_month", "reason", "record")


def stop_on_unknown_values(rejected: DataFrame, what: str) -> None:
    """Stop before writing if rows were rejected for a value the pipeline does not know.

    A new status, channel or event type in the source would otherwise only add rows to
    rejected_rows while the run reports success (settings.MAX_UNKNOWN_VALUE_ROWS).
    """
    found = rejected.filter(F.col("reason").isin(schemas.UNKNOWN_VALUE_REASONS)).groupBy("reason").count().collect()
    total = sum(row["count"] for row in found)
    if total > settings.MAX_UNKNOWN_VALUE_ROWS:
        detail = ", ".join(f"{row['count']} with {row['reason']}" for row in found)
        raise ValueError(
            f"{total} {what} carry a value the pipeline does not know ({detail}): the source has probably "
            "added one. Stopped before writing; see runbooks/recovery.md, section 8."
        )


def rejected_rows(*parts: DataFrame, reason_column: str = "reason") -> DataFrame:
    """Combine the rows each check rejected into the shape replace_rejected writes.

    Every part must have record_month, record and its reason in reason_column; other
    columns are dropped. Used by every load stage, so the rejected-row columns are
    defined here only.
    """
    shaped = []
    for part in parts:
        if reason_column != "reason":
            # A source column may also be called reason (Finance's corrections have one);
            # drop it so the reject reason takes its name.
            part = part.drop("reason").withColumnRenamed(reason_column, "reason")
        shaped.append(part.select(*REJECTED_COLUMNS))
    combined = shaped[0]
    for part in shaped[1:]:
        combined = combined.unionByName(part)
    return combined


def replace_rejected(spark, rejected: DataFrame, source: str, month: str | None = None) -> int:
    """Replace one source's rejected rows (for one month, or all) with a new set.

    One overwrite, so readers see the old set or the new one, never a half-replaced table.
    rejected must have the columns in REJECTED_COLUMNS (see rejected_rows). Returns the
    number of rows written.
    """
    scope = F.col("source") == source
    if month:
        scope = scope & (F.col("record_month") == month)
    rows = rejected.select(
        F.lit(source).alias("source"),
        *REJECTED_COLUMNS,
        F.current_timestamp().alias("rejected_at"),
    )
    rows.writeTo(settings.REJECTED_ROWS_TABLE).overwrite(scope)
    return rejected.count()
