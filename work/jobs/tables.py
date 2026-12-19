"""Definitions of the tables that jobs append to or partly replace, and the shared
way of recording rejected rows.

order_lines, events, rejected_rows and run_log are created here, with their columns,
types and partitioning, so their shape is written in one place; jobs call
ensure_tables() before writing. products, promotions, promo_performance and
applied_corrections are rebuilt whole on every run (createOrReplace), so their shape
is the select in the job that builds them.
"""

import settings
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Order lines, split into one folder per month of order_ts, so a single month can
# be rewritten without touching the others.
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
    export_date     DATE
)
USING iceberg
PARTITIONED BY (months(order_ts))
"""

# Clickstream events from both storefront platforms, with one set of event names,
# prices in cedis and guests marked the same way. Split by month of event_ts.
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
PARTITIONED BY (months(event_ts))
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
    """Create any curated table that doesn't exist yet. Existing tables are left as they are."""
    for ddl in TABLE_DDLS:
        spark.sql(ddl)


# The columns every job hands to replace_rejected, in this order.
REJECTED_COLUMNS = ("record_month", "reason", "record")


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
