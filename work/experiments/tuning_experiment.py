"""Shuffle-partition and adaptive-execution runs for docs/runtime_report.md, measured in the Spark UI.

The query is the heaviest shuffle in the pipeline: grouping all 107 million events by
event_id to find repeats (load_events.py). It runs under each setting in turn, twice,
and the result lines give the time, the shuffle written, the spill to memory and disk,
and the most uneven stage (slowest task against the median), all from the Spark UI.

Run inside the container from ~/work/experiments, with nothing else running:
    spark-submit tuning_experiment.py
Reads the events table only; changes nothing.
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))

import evidence
import settings
import ui_metrics
from pyspark.sql import functions as F

# label: (spark.sql.adaptive.enabled, spark.sql.shuffle.partitions, coalescing after the shuffle, advisory size)
SETTINGS = {
    "off-200": ("adaptive off, 200 shuffle partitions (Spark's default number)", "false", "200", "true", "64MB"),
    "off-16": ("adaptive off, 16 shuffle partitions", "false", "16", "true", "64MB"),
    "off-1000": ("adaptive off, 1,000 shuffle partitions", "false", "1000", "true", "64MB"),
    "on-200": ("adaptive on, 200 shuffle partitions (Spark's defaults)", "true", "200", "true", "64MB"),
    "on-1000": ("adaptive on, 1,000 shuffle partitions to start", "true", "1000", "true", "64MB"),
    "on-200-no-coalesce": (
        "adaptive on, 200 partitions, no coalescing after the shuffle",
        "true",
        "200",
        "false",
        "64MB",
    ),
    "on-200-16mb": ("adaptive on, 200 partitions, coalesced to 16 MB instead of 64 MB", "true", "200", "true", "16MB"),
}


def main() -> None:
    parser = argparse.ArgumentParser(description="Shuffle and adaptive execution, before and after.")
    parser.add_argument("--out", default="/home/jovyan/work/tuning_experiments.md", help="file to append results to")
    parser.add_argument("--cases", nargs="+", choices=list(SETTINGS), default=list(SETTINGS), help="settings to run")
    args = parser.parse_args()
    with settings.spark_session("tuning_experiment") as spark:
        events = spark.table(settings.EVENTS_TABLE)
        events.select("event_id").count()  # read once first, so every setting starts from a warm disk cache

        lines = ["### Repeat detection over every event (group by event_id)"]
        for case in args.cases:
            label, adaptive, partitions, coalesce, advisory = SETTINGS[case]
            spark.conf.set("spark.sql.adaptive.enabled", adaptive)
            spark.conf.set("spark.sql.shuffle.partitions", partitions)
            spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", coalesce)
            spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", advisory)
            for attempt in (1, 2):
                seconds, _, m = ui_metrics.timed(
                    spark,
                    f"{label} #{attempt}",
                    lambda: events.groupBy("event_id").count().filter(F.col("count") > 1).count(),
                )
                lines.append(
                    f"- {label}, run {attempt}: {seconds:.1f} s, {m['tasks']} tasks, shuffle written "
                    f"{ui_metrics.mb(m['shuffle_written'])}, spill {ui_metrics.mb(m['spill_memory'])} in memory and "
                    f"{ui_metrics.mb(m['spill_disk'])} on disk, slowest task {m['slowest_task_vs_median']} times the "
                    f"median ({m['most_uneven_stage']})"
                )
                print(lines[-1], flush=True)
        evidence.add_block(args.out, lines)


if __name__ == "__main__":
    main()
