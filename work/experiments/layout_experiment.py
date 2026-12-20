"""File-layout experiments for ADR-003 and docs/runtime_report.md: real runs, measured in the Spark UI.

Run inside the container from ~/work/experiments, with nothing else running:
    spark-submit layout_experiment.py day-vs-month   # one day of events: month files against day files
    spark-submit layout_experiment.py ninety-days     # Adwoa's last 90 days: month files against day files
    spark-submit layout_experiment.py compression     # one month of events, four Parquet codecs
    spark-submit layout_experiment.py file-count      # one month of events, written as 4 to 1,024 files
Each prints its result lines and adds them to --out as one block stamped with the run time.
The two layouts are compared on the same table: the snapshot in month files before the
mid-lab change, and the table now, in day files. The compression and
file-count cases write plain Parquet copies under /home/jovyan/lake/experiments (allowed
for experiments; nothing Adwoa queries), and delete them at the end. Reads the curated
tables only; changes none of them.
"""

import argparse
import functools
import glob
import os
import shutil
import statistics
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))

import evidence
import pyarrow.parquet as pq
import settings
import ui_metrics
from pyspark.sql import functions as F

SCRATCH = "/home/jovyan/lake/experiments"
REPEATS = 3  # timed runs, after one untimed warm-up run, so the median is of warm runs only
# The last snapshot of the events table in month files, made before the mid-lab change to day
# files (docs/evidence/midlab_events_layout.txt, 19 December 19:13). Snapshots are kept 30 days.
MONTH_LAYOUT_SNAPSHOT = 5177055655761408813
ONE_DAY = ("2025-10-15", "2025-10-16")
MONTH = ("2025-11-01", "2025-12-01")
ADWOA_COLUMNS = ["event_ts", "product_id", "event_type"]
READ_COLUMNS = ["event_type", "price_ghs"]


def column_bytes(paths: list, columns: list) -> int:
    """Compressed bytes of the named columns in the given Parquet files, from their footers.

    This is what a query that reads those columns from those files has to scan. Spark's
    UI does not report bytes read for Iceberg tables, so the footers are the measurement.
    """
    total = 0
    for path in paths:
        metadata = pq.ParquetFile(path).metadata
        names = [metadata.schema.column(i).name for i in range(metadata.num_columns)]
        wanted = [names.index(c) for c in columns]
        for group in range(metadata.num_row_groups):
            total += sum(metadata.row_group(group).column(i).total_compressed_size for i in wanted)
    return total


def adwoa_query(spark, events, start: str, end: str):
    """Events by day, category and type for a time range: the shape of Adwoa's new questions."""
    products = spark.table(settings.PRODUCTS_TABLE).select("product_id", "category")
    window = (F.col("event_ts") >= F.lit(start).cast("timestamp")) & (F.col("event_ts") < F.lit(end).cast("timestamp"))
    return (
        events.filter(window)
        .join(F.broadcast(products), "product_id", "left")
        .groupBy(F.to_date("event_ts").alias("day"), "category", "event_type")
        .count()
        .collect()
    )


def measure(spark, label: str, action, scanned: str) -> str:
    """Run action once untimed, then REPEATS times; report the median time, rows read and bytes scanned."""
    action()  # warm-up: the first run also loads the table's metadata, so it is left out
    times, metrics = [], None
    for attempt in range(REPEATS):
        seconds, _, metrics = ui_metrics.timed(spark, f"{label} #{attempt + 1}", action)
        times.append(seconds)
    return (
        f"- {label}: median {statistics.median(times):.2f} s (runs {', '.join(f'{t:.2f}' for t in times)}), "
        f"{metrics['rows_read']:,} rows read, {scanned}, {metrics['tasks']} tasks"
    )


def parquet_in(path: str) -> list:
    return glob.glob(f"{path}/*.parquet")


def folder_size(path: str) -> tuple[int, int]:
    """(Parquet files, total bytes) under a folder."""
    files = [os.path.join(d, n) for d, _, names in os.walk(path) for n in names if n.endswith(".parquet")]
    return len(files), sum(os.path.getsize(f) for f in files)


def files_read(events, start: str, end: str) -> list:
    """The data files that hold rows in [start, end), whatever version of the table `events` is."""
    window = (F.col("event_ts") >= F.lit(start).cast("timestamp")) & (F.col("event_ts") < F.lit(end).cast("timestamp"))
    rows = events.filter(window).select(F.col("_file").alias("path")).distinct().collect()  # Iceberg's file column
    return [row["path"].removeprefix("file:").replace("///", "/") for row in rows]


def day_vs_month(spark) -> list:
    """The same day, 15 October 2025, in month files (an earlier snapshot) and in day files (now)."""
    return compare_layouts(spark, "one day (15 Oct 2025)", *ONE_DAY)


def compare_layouts(spark, period: str, start: str, end: str) -> list:
    """Run Adwoa's query for [start, end) on the month-file snapshot and on the day-file table now."""
    layouts = [
        ("month files", spark.sql(f"SELECT * FROM {settings.EVENTS_TABLE} VERSION AS OF {MONTH_LAYOUT_SNAPSHOT}")),
        ("day files", spark.table(settings.EVENTS_TABLE)),
    ]
    lines = []
    for layout, events in layouts:
        files = files_read(events, start, end)
        scanned = f"{len(files)} files opened, {ui_metrics.mb(column_bytes(files, ADWOA_COLUMNS))} scanned"
        query = functools.partial(adwoa_query, spark, events, start, end)
        lines.append(measure(spark, f"{period}, {layout}", query, scanned))
    return lines


def ninety_days(spark) -> list:
    """Adwoa's last 90 days, 3 July to 30 September 2026, read from both layouts as day_vs_month does."""
    return compare_layouts(spark, "last 90 days, 3 Jul to 30 Sep 2026", "2026-07-03", "2026-10-01")


def month_of_events(spark):
    window = (F.col("event_ts") >= F.lit(MONTH[0]).cast("timestamp")) & (
        F.col("event_ts") < F.lit(MONTH[1]).cast("timestamp")
    )
    month = spark.table(settings.EVENTS_TABLE).filter(window).cache()
    month.count()
    return month


def read_query(spark, path: str):
    return lambda: spark.read.parquet(path).groupBy("event_type").agg(F.count("*"), F.sum("price_ghs")).collect()


def compression(spark) -> list:
    month, lines = month_of_events(spark), []
    for codec in ("uncompressed", "snappy", "gzip", "zstd"):
        path = f"{SCRATCH}/compression_{codec}"
        seconds, _, _ = ui_metrics.timed(
            spark,
            f"write {codec}",
            lambda codec=codec, path=path: (
                month.coalesce(4).write.mode("overwrite").option("compression", codec).parquet(path)
            ),
        )
        files, size = folder_size(path)
        lines.append(f"- {codec}: written in {seconds:.1f} s, {files} files, {ui_metrics.mb(size)} on disk")
        scanned = f"{ui_metrics.mb(column_bytes(parquet_in(path), READ_COLUMNS))} scanned"
        lines.append("  " + measure(spark, f"{codec}, count and sum by type", read_query(spark, path), scanned))
    shutil.rmtree(SCRATCH, ignore_errors=True)
    return lines


def file_count(spark) -> list:
    month, lines = month_of_events(spark), []
    for count in (4, 64, 1024):
        path = f"{SCRATCH}/files_{count}"
        month.repartition(count).write.mode("overwrite").option("compression", "zstd").parquet(path)
        files, size = folder_size(path)
        lines.append(f"- {files} files, average {ui_metrics.mb(size // files)}")
        scanned = f"{ui_metrics.mb(column_bytes(parquet_in(path), READ_COLUMNS))} scanned"
        lines.append("  " + measure(spark, f"{files} files, count and sum by type", read_query(spark, path), scanned))
    shutil.rmtree(SCRATCH, ignore_errors=True)
    return lines


CASES = {"day-vs-month": day_vs_month, "ninety-days": ninety_days, "compression": compression, "file-count": file_count}


def main() -> None:
    parser = argparse.ArgumentParser(description="File-layout experiments.")
    parser.add_argument("case", choices=sorted(CASES))
    parser.add_argument("--out", default="/home/jovyan/work/layout_experiments.md", help="file to append results to")
    args = parser.parse_args()
    with settings.spark_session(f"layout_{args.case}") as spark:
        lines = [f"### {args.case}"] + CASES[args.case](spark)
        evidence.add_block(args.out, lines)
        print("\n".join(lines))


if __name__ == "__main__":
    main()
