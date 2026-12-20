"""Load both storefront platforms' clickstream into the curated events table.

Fixes from data_findings.md:
- finding 2: the platforms name events differently; both are mapped to one set of names.
- finding 3: the new platform re-sent batches; one row is kept per event_id and the
  later copies are recorded as rejected.
- finding 8: guests are empty on the old platform and 0 on the new one; both become empty.
- finding 10: events outside the history period are rejected.
- finding 14: old prices are cedis (double), new prices are pesewas; both become cedis
  with 2 decimal places.
Events are dated by event_ts, never by the folder they arrived in. Rows that fail a
check are stored in rejected_rows with the reason, so every raw row is accounted for.
"""

import argparse
import os

import schemas
import settings
import tables
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, IntegerType

SOURCE = "events"

PESEWAS_PER_CEDI = 100  # the new platform stores prices in pesewas (finding 14)

# Each platform's raw columns, its folder columns, and its label in the curated table.
# Old folders are year=YYYY/month=MM; new folders are ingest_date=YYYY-MM-DD.
PLATFORMS = {
    "old_platform": {
        "label": "old",
        "columns": schemas.OLD_EVENT_VERSIONS["old_platform"],
        "folder_columns": [("year", IntegerType()), ("month", IntegerType())],
    },
    "new_platform": {
        "label": "new",
        "columns": schemas.NEW_EVENT_VERSIONS["new_platform"],
        "folder_columns": [("ingest_date", DateType())],
    },
}


def folder_date(version: str):
    """The date of the folder a row came from: the first of the month (old) or the ingest day (new)."""
    if version == "old_platform":
        return F.make_date("year", "month", F.lit(1))
    return F.col("ingest_date")


def read_platform(spark, base: str, version: str, files: list, month: str | None = None) -> DataFrame:
    """Read one platform's files with its own schema, keeping the raw row as JSON for rejected rows.

    For a one-month run, only the folders that can hold that month's events are read:
    from the first day of the month to MAX_FOLDER_LAG_DAYS after its last day.
    """
    platform = PLATFORMS[version]
    raw_names = [name for name, _, _ in platform["columns"]]
    read_schema = schemas.spark_schema(platform["columns"] + [(n, t, None) for n, t in platform["folder_columns"]])
    rows = (
        spark.read.schema(read_schema)
        .option("basePath", f"{base}/clickstream")  # turns the folder names into columns
        # The folders, not the 9,229 file paths: listing a few hundred folders takes seconds,
        # checking each file path took 37 s (docs/runtime_report.md, tuning step 2).
        .parquet(*sorted({os.path.dirname(path) for path in files}))
        .withColumn("folder_date", folder_date(version))
    )
    if month:
        month_start = F.to_date(F.lit(f"{month}-01"))
        rows = rows.filter(
            F.col("folder_date").between(month_start, F.date_add(F.last_day(month_start), settings.MAX_FOLDER_LAG_DAYS))
        )
    return (
        rows.withColumn("source_file", F.col("_metadata.file_path"))
        # Empty fields are kept in the JSON, so the record shows the raw row exactly.
        .withColumn("record", F.to_json(F.struct(*raw_names), {"ignoreNullFields": "false"}))
        .withColumn("platform", F.lit(platform["label"]))
        # Old times have no time zone; the session clock is UTC, so the wall-clock time is kept.
        .withColumn("event_ts", F.col("event_ts").cast("timestamp"))
        .drop(*[name for name, _ in platform["folder_columns"]])
    )


def read_events(spark, base: str, month: str | None = None) -> DataFrame:
    """Check every clickstream file against the two platform schemas, then read and combine them."""
    versions = {**schemas.OLD_EVENT_VERSIONS, **schemas.NEW_EVENT_VERSIONS}
    groups = schemas.group_files_by_version(schemas.parquet_files(f"{base}/clickstream"), versions)
    # Each platform is read by folder, so a folder must hold one platform's files only.
    folders = {version: {os.path.dirname(path) for path in files} for version, files in groups.items()}
    shared = set.intersection(*folders.values()) if len(folders) > 1 else set()
    if shared:
        raise schemas.SchemaContractError(f"Folders hold files from both platforms: {sorted(shared)[:5]}.")
    parts = [read_platform(spark, base, version, files, month) for version, files in groups.items()]
    both_platforms = parts[0]
    for part in parts[1:]:
        both_platforms = both_platforms.unionByName(part, allowMissingColumns=True)
    # Only one platform has each of these columns; the other gets them empty.
    missing = [c for c in ("price_ghs", "price_pesewas", "app_version") if c not in both_platforms.columns]
    with_all_columns = both_platforms.withColumns({column: F.lit(None) for column in missing})
    return with_all_columns.withColumn(
        "record_month", F.coalesce(F.date_format("event_ts", "yyyy-MM"), F.lit("unknown"))
    )


def curated_values(rows: DataFrame) -> DataFrame:
    """Add the curated event name, price in cedis and customer id, next to the raw columns."""
    names = F.create_map(*[F.lit(part) for pair in schemas.EVENT_TYPE_NAMES.items() for part in pair])
    return (
        rows.withColumn("curated_type", names[F.col("event_type")])
        .withColumn(
            "curated_price",
            F.coalesce(
                # Spark rounds a double half up from its shortest decimal form, so 2.675 gives 2.68.
                F.round("price_ghs", 2).cast(schemas.MONEY),
                (F.col("price_pesewas").cast("decimal(18, 0)") / PESEWAS_PER_CEDI).cast(schemas.MONEY),
            ),
        )
        # 0 marks a guest on the new platform; empty marks a guest on the old one.
        .withColumn("curated_customer", F.when(F.col("customer_id") != 0, F.col("customer_id")))
    )


def reject_reason():
    """The first check a row fails, or null when it passes them all."""
    in_history = tables.time_range("event_ts", None)
    return (
        F.when(F.col("event_id").isNull(), schemas.REASON_MISSING_EVENT_ID)
        .when(F.col("event_ts").isNull() | ~in_history, schemas.REASON_EVENT_TIME_OUTSIDE_HISTORY)
        .when(F.col("curated_type").isNull(), schemas.REASON_UNKNOWN_EVENT_TYPE)
        # Only searches have no product; any other event without one would drop out of every category.
        .when(F.col("product_id").isNull() & (F.col("curated_type") != "search"), schemas.REASON_MISSING_PRODUCT)
        .when(
            (F.col("curated_price").isNull() & (F.col("curated_type") != "search")) | (F.col("curated_price") < 0),
            schemas.REASON_BAD_EVENT_PRICE,
        )
    )


def count_raw(rows: DataFrame, month: str | None = None) -> int:
    """Count the raw rows, and on a full load check that every event sits within
    MAX_FOLDER_LAG_DAYS of its month, so one-month reruns read every folder they need."""
    if month:
        return rows.count()
    month_start = F.trunc("event_ts", "month")
    outside_window = (F.col("folder_date") < month_start) | (
        F.col("folder_date") > F.date_add(F.last_day("event_ts"), settings.MAX_FOLDER_LAG_DAYS)
    )
    raw_counts = rows.agg(
        F.count("*").alias("raw"),
        F.sum(F.when(F.col("event_ts").isNotNull() & outside_window, 1).otherwise(0)).alias("outside_window"),
    ).first()
    if raw_counts["outside_window"]:
        raise ValueError(
            f"{raw_counts['outside_window']} events arrived in a folder outside their month's reading window. "
            "A one-month rerun would miss them. Raise MAX_FOLDER_LAG_DAYS in settings.py and rerun."
        )
    return raw_counts["raw"]


def keep_first_delivery(passed: DataFrame, repeated_ids: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split events that passed the checks into (kept, superseded) (finding 3).

    Only events whose id is in repeated_ids go through the window; the rest are kept as
    they are. Of each repeated event, the first delivery is kept: the earliest folder, then
    the file name. Every later copy is superseded, with the reason.
    """
    flagged = passed.join(F.broadcast(repeated_ids), "event_id", "left")
    single = flagged.filter(F.col("repeated").isNull())
    first_delivery = Window.partitionBy("event_id").orderBy("folder_date", "source_file")
    ranked = flagged.filter(F.col("repeated")).withColumn("delivery", F.row_number().over(first_delivery))
    kept = single.unionByName(ranked.filter(F.col("delivery") == 1).drop("delivery")).drop("repeated")
    superseded = (
        ranked.filter(F.col("delivery") > 1)
        .drop("delivery", "repeated")
        .withColumn("reason", F.lit(schemas.REASON_REPEATED_EVENT))
    )
    return kept, superseded


def build(spark, base: str, month: str | None = None):
    """Return (clean events, rejected rows, raw row count) for all months or one month."""
    rows = read_events(spark, base, month)
    if month:
        rows = rows.filter(F.col("record_month") == month)
    raw_count = count_raw(rows, month)

    # Repeats are rare (finding 3), so only events whose id appears more than once go
    # through the window; the rest are kept as they are, without a full shuffle. The ids
    # are found from the raw rows, so Spark reads only the event_id column for this step
    # (docs/runtime_report.md, tuning step 2). A copy that fails a check is rejected for
    # that reason below, and the window only ranks the copies that passed.
    repeated_ids = (
        rows.filter(F.col("event_id").isNotNull())
        .groupBy("event_id")
        .count()
        .filter(F.col("count") > 1)
        .select("event_id", F.lit(True).alias("repeated"))
        .persist()
    )

    checked = curated_values(rows).withColumn("reason", reject_reason())
    passed = checked.filter(F.col("reason").isNull())
    failed = checked.filter(F.col("reason").isNotNull())
    kept, superseded = keep_first_delivery(passed, repeated_ids)

    clean = kept.select(
        "event_id",
        "session_id",
        F.col("curated_customer").alias("customer_id"),
        "product_id",
        F.col("curated_type").alias("event_type"),
        "event_ts",
        F.col("curated_price").alias("price_ghs"),
        "device",
        "city",
        "referrer",
        "order_id",
        "platform",
        "app_version",
    )
    rejected = tables.rejected_rows(failed, superseded)
    return clean, rejected, raw_count, repeated_ids


def count_loaded(spark, month: str | None = None) -> int:
    """Count the events in the table for the run's scope, from the table itself.

    Counting the written table avoids keeping 100 million rows in memory just to count them.
    """
    events = spark.table(settings.EVENTS_TABLE)
    # A month run counts the same range the write replaced (tables.time_range), so the count and the
    # overwrite agree; a full run replaced the whole table and counts all of it.
    in_scope = events.filter(tables.time_range("event_ts", month)) if month else events
    return in_scope.count()


def run(spark, dataset: str, month: str | None = None) -> dict:
    """Load events for all months, or replace one month. Returns the counts for the run log."""
    base = settings.source_path(dataset)
    if month:
        settings.check_month(month)
    tables.ensure_tables(spark)

    clean, rejected, raw_count, repeated_ids = build(spark, base, month)
    rejected = rejected.persist()
    rejected_count = rejected.count()
    if rejected_count == raw_count:
        raise ValueError(f"No events passed the checks for {month or 'the whole history'}. Stopped before writing.")
    tables.stop_on_unknown_values(rejected, "events")

    # Replaces the run's month (or the whole history) and leaves the other months alone.
    clean.writeTo(settings.EVENTS_TABLE).overwrite(tables.time_range("event_ts", month))
    tables.replace_rejected(spark, rejected, SOURCE, month)
    counts = {"raw": raw_count, "loaded": count_loaded(spark, month), "rejected": rejected_count}
    rejected.unpersist()
    repeated_ids.unpersist()

    # Checked after the write: counting the clean events first would read all of them a fourth
    # time (about 2 to 3 minutes of a full run). A failure here stops the run before the report,
    # and reconcile fails until the stage is rerun (runbooks/recovery.md, section 8).
    if counts["raw"] != counts["loaded"] + counts["rejected"]:
        raise ValueError(f"Event counts do not add up: {counts}.")
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Load both platforms' clickstream into the lake.")
    parser.add_argument("--dataset", choices=settings.DATASETS, default="history")
    parser.add_argument("--month", help="Reprocess one month only, for example 2025-11.")
    args = parser.parse_args()

    with settings.holding_run_lock(f"load_events on {args.dataset}"), settings.spark_session("load_events") as spark:
        print("load_events finished:", run(spark, args.dataset, args.month))
