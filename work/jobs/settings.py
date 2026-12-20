"""Shared settings for every Kloud Kart job.

One place for the data paths, the table names, the history period and the
Spark session, so no job repeats them.
"""

import contextlib
import os
import re
from contextlib import contextmanager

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
# Every curated table by its short name, for the tools that work on any of them
# (maintain_tables.py, remove_orphan_files.py, rollback.py), and the catalog they live in.
CURATED_TABLES = {
    "products": PRODUCTS_TABLE,
    "promotions": PROMOTIONS_TABLE,
    "order_lines": ORDER_LINES_TABLE,
    "events": EVENTS_TABLE,
    "rejected_rows": REJECTED_ROWS_TABLE,
    "promo_performance": PROMO_PERFORMANCE_TABLE,
    "applied_corrections": APPLIED_CORRECTIONS_TABLE,
    "run_log": RUN_LOG_TABLE,
}
CATALOG = NAMESPACE.split(".")[0]

# The history period Nana asked about: from HISTORY_START (included) up to
# HISTORY_END (not included). Events outside it are rejected (data_findings.md, finding 10).
HISTORY_START = "2024-10-01"
HISTORY_END = "2026-10-01"

# The most days between an event's own date and the folder it was delivered in.
# Old platform folders are monthly and hold events from up to a few days before
# their month; new platform folders are daily, and the latest delivery in the full
# history is 6 days (events of 10 February 2026 re-sent in the 16 February folder,
# data_findings.md, finding 3). The full load found no event outside this limit. A one-month
# rerun reads folders up to this many days after the month ends. The full load
# checks every event against this limit and stops if one is later.
MAX_FOLDER_LAG_DAYS = 7

# A source that changes meaning without changing its schema (Drill 2's quiet case) would
# otherwise reach rejected_rows or the tables while the run reports success:
# - a status, channel or event type the pipeline does not know means the source added one.
#   None exist in the history, so any such row stops the load stage before it writes.
# - an order line priced more than PRICE_RANGE_FACTOR times above or below its product's
#   list price, or discounted by more than its value, means prices changed unit or meaning
#   (pesewas for cedis, a percentage for an amount). Every history line is at its list price
#   or free, so a share over MAX_OUT_OF_RANGE_SHARE of the loaded lines stops the stage.
#   1%, not 0: a change of unit or meaning affects nearly every line, so 1% still catches it
#   at once, while a handful of mispriced lines in a future export does not stop the history (ADR-004).
MAX_UNKNOWN_VALUE_ROWS = 0
PRICE_RANGE_FACTOR = 10
MAX_OUT_OF_RANGE_SHARE = 0.01

# Every source uses the same clock, UTC, which is also Ghana time (data_findings.md,
# what looked wrong but isn't). Set explicitly so results don't depend on the machine.
SESSION_TIME_ZONE = "UTC"

# One pipeline run at a time on the lake. run_pipeline holds this file while it runs,
# and the tools that change tables (rollback.py, remove_orphan_files.py --delete)
# refuse to start while it exists. A run that is killed outright (kill -9, the machine
# switched off) leaves it behind: runbooks/recovery.md, section 6, says how to confirm
# that nothing is running and remove it.
RUN_LOCK = "/home/jovyan/lake/pipeline.lock"
# A run stopped when Spark is already gone cannot write its stop to run_log, so it adds a
# line here instead, next to the lock (runbooks/recovery.md, section 7).
STOPPED_RUNS_FILE = "/home/jovyan/lake/stopped_runs.log"


class RunInProgressError(RuntimeError):
    """Another pipeline run holds the lake, or left its lock behind."""


def acquire_run_lock(description: str) -> None:
    """Create the run lock, or stop if it already exists. Creating it is one step, so two
    runs that start at the same moment cannot both get it."""
    try:
        handle = os.open(RUN_LOCK, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        raise RunInProgressError(_lock_message()) from None
    with os.fdopen(handle, "w") as lock:
        lock.write(description)


@contextmanager
def holding_run_lock(description: str):
    """Hold the run lock for a block of work: every script that changes tables runs inside one."""
    acquire_run_lock(description)
    try:
        yield
    finally:
        release_run_lock()


def release_run_lock() -> None:
    """Remove the run lock. Missing is fine: there is nothing to release."""
    try:
        os.remove(RUN_LOCK)
    except FileNotFoundError:
        pass


def _lock_message() -> str:
    with open(RUN_LOCK) as lock:
        holder = lock.read().strip()
    return (
        f"A pipeline run holds the lake ({holder}). Wait for it to finish. If it was killed, confirm that "
        f"nothing is running, then remove {RUN_LOCK} (runbooks/recovery.md, section 6)."
    )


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


def month_bounds(month: str) -> tuple[str, str]:
    """The first day of a month and of the month after it, for example ('2025-11-01', '2025-12-01')."""
    year, number = int(month[:4]), int(month[5:])
    following = f"{year + 1}-01" if number == 12 else f"{year}-{number + 1:02d}"
    return f"{month}-01", f"{following}-01"


# After a shuffle, adaptive execution merges small partitions up to this size. Spark's 64 MB
# made the pipeline's heaviest shuffle (grouping 107 million events by id) spill 1.2 to 1.4 GB
# to disk and take 108 to 110 s; 16 MB took 74 to 82 s over four runs with 0.3 to 0.4 GB spilled
# (docs/runtime_report.md, tuning step 3; docs/evidence/tuning_experiments.md).
SHUFFLE_PARTITION_TARGET = "16MB"


@contextlib.contextmanager
def spark_session(app_name: str):
    """A Spark session for one script, stopped when the script ends, even on an error."""
    spark = get_spark(app_name)
    try:
        yield spark
    finally:
        spark.stop()


def get_spark(app_name: str) -> SparkSession:
    """Start (or reuse) the Spark session. It creates nothing; writing jobs call tables.ensure_tables."""
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", SESSION_TIME_ZONE)
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", SHUFFLE_PARTITION_TARGET)
        .getOrCreate()
    )
    # Show only warnings and errors, so each job's own messages stay readable.
    spark.sparkContext.setLogLevel("WARN")
    return spark
