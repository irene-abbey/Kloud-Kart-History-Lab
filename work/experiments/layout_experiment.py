"""File-layout experiments for ADR-003 and docs/runtime_report.md: real runs, measured in the Spark UI.

Run inside the container from ~/work/experiments, with nothing else running:
    spark-submit layout_experiment.py day-vs-month   # one day of events: month files against day files
    spark-submit layout_experiment.py ninety-days     # Adwoa's last 90 days, on the table as it is now
    spark-submit layout_experiment.py compression     # one month of events, four Parquet codecs
    spark-submit layout_experiment.py file-count      # one month of events, written as 4 to 1,024 files
Each prints one result line per case and appends it to --out. The compression and
file-count cases write plain Parquet copies under /home/jovyan/lake/experiments (allowed
for experiments; nothing Adwoa queries), and delete them at the end. Reads the curated
tables only; changes none of them.
"""

import argparse
import glob
import os
import shutil
import statistics
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))

import pyarrow.parquet as pq
import settings
import ui_metrics
from pyspark.sql import functions as F

SCRATCH = "/home/jovyan/lake/experiments"
REPEATS = 3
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


def planned_files(spark, start: str, end: str) -> list:
    """The events table's data files a query for [start, end) has to open: those whose event
    times overlap the range, which is what partition and file-statistics pruning leave."""
    rows = spark.sql(
        f"SELECT file_path FROM {settings.EVENTS_TABLE}.files "
        f"WHERE readable_metrics.event_ts.upper_bound >= TIMESTAMP '{start}' "
        f"AND readable_metrics.event_ts.lower_bound < TIMESTAMP '{end}'"
    ).collect()
    return [row["file_path"].removeprefix("file:").replace("///", "/") for row in rows]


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
    """Run action REPEATS times; report the median time, the rows Spark read and the bytes scanned."""
    times, metrics = [], None
    for attempt in range(REPEATS):
        seconds, _, metrics = ui_metrics.timed(spark, f"{label} #{attempt + 1}", action)
        times.append(seconds)
    return (
        f"- {label}: median {statistics.median(times):.2f} s (runs {', '.join(f'{t:.2f}' for t in times)}), "
        f"{metrics['rows_read']:,} rows read, {scanned}, {metrics['tasks']} tasks"
    )


def scan_of(spark, start: str, end: str) -> str:
    files = planned_files(spark, start, end)
    return f"{len(files)} files opened, {ui_metrics.mb(column_bytes(files, ADWOA_COLUMNS))} scanned"


def parquet_in(path: str) -> list:
    return glob.glob(f"{path}/*.parquet")


def folder_size(path: str) -> tuple[int, int]:
    """(Parquet files, total bytes) under a folder."""
    files = [os.path.join(d, n) for d, _, names in os.walk(path) for n in names if n.endswith(".parquet")]
    return len(files), sum(os.path.getsize(f) for f in files)


def day_vs_month(spark) -> list:
    events = spark.table(settings.EVENTS_TABLE)
    cases = [
        ("one day in month files (15 Oct 2025)", "2025-10-15", "2025-10-16"),
        ("one day in day files (15 Nov 2025)", "2025-11-15", "2025-11-16"),
    ]
    return [
        measure(spark, label, lambda s=start, e=end: adwoa_query(spark, events, s, e), scan_of(spark, start, end))
        for label, start, end in cases
    ]


def ninety_days(spark) -> list:
    events = spark.table(settings.EVENTS_TABLE)
    start, end = "2026-07-03", "2026-10-01"
    specs = spark.sql(
        f"SELECT DISTINCT spec_id FROM {settings.EVENTS_TABLE}.files "
        f"WHERE readable_metrics.event_ts.upper_bound >= TIMESTAMP '{start}' "
        f"AND readable_metrics.event_ts.lower_bound < TIMESTAMP '{end}'"
    ).collect()
    layout = "day files" if [row["spec_id"] for row in specs] == [1] else "month files"
    return [
        measure(
            spark,
            f"last 90 days, 3 Jul to 30 Sep 2026, {layout}",
            lambda: adwoa_query(spark, events, start, end),
            scan_of(spark, start, end),
        )
    ]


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
    spark = settings.get_spark(f"layout_{args.case}")
    lines = [f"### {args.case}"] + CASES[args.case](spark)
    with open(args.out, "a", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n\n")
    print("\n".join(lines))
    spark.stop()


if __name__ == "__main__":
    main()
