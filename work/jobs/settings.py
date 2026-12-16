"""Shared settings for every Kloud Kart job.

One place for the data paths, the table names, the history period and the
Spark session, so no job repeats them.
"""

import os
import re

from pyspark.sql import SparkSession

# Raw exports written by generate_history.py. Read-only: never change, move or
# delete anything under here.
DATA_ROOT = "/home/jovyan/data"
DATASETS = ("dev", "history")

# Curated tables live in the Iceberg catalog "lake" (set up in spark-defaults.conf).
# The full history writes to lake.kloudkart, the tables Adwoa queries. The 2% dev
# copy must write somewhere else, so a test run never replaces them: run it with
# KK_NAMESPACE=lake.kloudkart_dev (runbooks/recovery.md, section 3). source_path()
# refuses any other pairing.
HISTORY_NAMESPACE = "lake.kloudkart"
NAMESPACE = os.environ.get("KK_NAMESPACE", HISTORY_NAMESPACE)
PRODUCTS_TABLE = f"{NAMESPACE}.products"
PROMOTIONS_TABLE = f"{NAMESPACE}.promotions"
ORDER_LINES_TABLE = f"{NAMESPACE}.order_lines"
EVENTS_TABLE = f"{NAMESPACE}.events"
REJECTED_ROWS_TABLE = f"{NAMESPACE}.rejected_rows"
PROMO_PERFORMANCE_TABLE = f"{NAMESPACE}.promo_performance"
APPLIED_CORRECTIONS_TABLE = f"{NAMESPACE}.applied_corrections"
RUN_LOG_TABLE = f"{NAMESPACE}.run_log"

# The history period Nana asked about: from HISTORY_START (included) up to
# HISTORY_END (not included). Events outside it are rejected (data_findings.md, finding 10).
HISTORY_START = "2024-10-01"
HISTORY_END = "2026-10-01"

# The most days between an event's own date and the folder it was delivered in.
# Old platform folders are monthly and hold events from up to a few days before
# their month; new platform folders are daily and hold events up to 6 days old on
# the dev sample (re-sent batches, data_findings.md, finding 3). A one-month
# rerun reads folders up to this many days after the month ends. The full load
# checks every event against this limit and stops if one is later.
MAX_FOLDER_LAG_DAYS = 7

# Every source uses the same clock, UTC, which is also Ghana time (data_findings.md,
# what looked wrong but isn't). Set explicitly so results don't depend on the machine.
SESSION_TIME_ZONE = "UTC"


def source_path(dataset: str) -> str:
    """Return the folder of one generated dataset, or stop if the name is unknown or
    the dataset would write to the other dataset's tables."""
    if dataset not in DATASETS:
        raise ValueError(f"Unknown dataset '{dataset}'. Use one of: {', '.join(DATASETS)}.")
    if (dataset == "history") != (NAMESPACE == HISTORY_NAMESPACE):
        raise ValueError(
            f"Dataset '{dataset}' must not write to {NAMESPACE}. The history uses {HISTORY_NAMESPACE}; "
            "the dev copy needs KK_NAMESPACE=lake.kloudkart_dev."
        )
    return f"{DATA_ROOT}/{dataset}"


def check_month(month: str) -> str:
    """Return a month like 2025-11 unchanged, or stop if it isn't a month inside the history."""
    if not re.fullmatch(r"\d{4}-\d{2}", month) or not 1 <= int(month[5:]) <= 12:
        raise ValueError(f"Month '{month}' must look like 2025-11.")
    if not HISTORY_START[:7] <= month < HISTORY_END[:7]:
        raise ValueError(f"Month {month} is outside the history ({HISTORY_START} to {HISTORY_END}, not included).")
    return month


def get_spark(app_name: str) -> SparkSession:
    """Start (or reuse) the Spark session and make sure the namespace exists."""
    spark = SparkSession.builder.appName(app_name).config("spark.sql.session.timeZone", SESSION_TIME_ZONE).getOrCreate()
    # Show only warnings and errors, so each job's own messages stay readable.
    spark.sparkContext.setLogLevel("WARN")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    return spark
