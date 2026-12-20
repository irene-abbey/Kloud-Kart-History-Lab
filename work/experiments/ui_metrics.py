"""Read a query's stage metrics from the Spark UI's REST API, the same numbers the UI shows.

Each experiment runs its query under a job group; this sums, over the stages of that
group's jobs: bytes and rows read, shuffle written, memory and disk spill, and task
time, and reports the most uneven stage (slowest task against the median task).
"""

import json
import time
import urllib.request


def _get(url: str):
    with urllib.request.urlopen(url, timeout=30) as response:
        return json.load(response)


def group_metrics(spark, group: str) -> dict:
    """Totals for the stages of every job run under the job group `group`."""
    time.sleep(2)  # the UI records finished stages a moment after the job returns
    sc = spark.sparkContext
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    stage_ids = {stage for job in _get(f"{base}/jobs") if job.get("jobGroup") == group for stage in job["stageIds"]}
    totals = {"bytes_read": 0, "rows_read": 0, "shuffle_written": 0, "spill_memory": 0, "spill_disk": 0, "tasks": 0}
    worst_ratio, worst_stage = 1.0, None
    for stage in _get(f"{base}/stages?status=complete"):
        if stage["stageId"] not in stage_ids:
            continue
        totals["bytes_read"] += stage["inputBytes"]
        totals["rows_read"] += stage["inputRecords"]
        totals["shuffle_written"] += stage["shuffleWriteBytes"]
        totals["spill_memory"] += stage["memoryBytesSpilled"]
        totals["spill_disk"] += stage["diskBytesSpilled"]
        totals["tasks"] += stage["numCompleteTasks"]
        if stage["numCompleteTasks"] >= 4:
            summary = _get(f"{base}/stages/{stage['stageId']}/{stage['attemptId']}/taskSummary?quantiles=0.5,1.0")
            median, slowest = summary["executorRunTime"]
            if median > 0 and slowest / median > worst_ratio:
                worst_ratio, worst_stage = slowest / median, f"stage {stage['stageId']}: {slowest / 1000:.1f} s max"
    totals["slowest_task_vs_median"] = round(worst_ratio, 1)
    totals["most_uneven_stage"] = worst_stage
    return totals


def mb(value: int) -> str:
    """Bytes as megabytes, for the result lines."""
    return f"{value / 1e6:,.1f} MB"


def timed(spark, group: str, action):
    """Run action() under a job group; return (seconds, its result, its UI metrics)."""
    spark.sparkContext.setJobGroup(group, group)
    started = time.perf_counter()
    result = action()
    seconds = time.perf_counter() - started
    spark.sparkContext.setJobGroup("", "")
    return seconds, result, group_metrics(spark, group)
