"""Run the Kloud Kart pipeline: every stage in order, from one place.

The stage order is written only here, in STAGES. Each stage's result is written
to the run_log table as soon as it finishes, so a run that stops midway still
shows what completed. If a stage fails, the later stages are marked as not run,
and the pipeline exits with an error code. Every stage replaces what it wrote
before, so a failed run can be rerun from the start, or from the failed stage
with --from-stage. --to-stage stops after a stage, for example to time the rebuild
without the checks that follow it.

Usage:
    KK_NAMESPACE=lake.kloudkart_dev spark-submit run_pipeline.py --dataset dev
    spark-submit run_pipeline.py --dataset history --month 2025-11
    spark-submit run_pipeline.py --dataset history --from-stage load_events
    spark-submit run_pipeline.py --dataset history --to-stage load_events
"""

import argparse
import os
import signal
import sys
import traceback
from dataclasses import dataclass
from datetime import UTC, datetime

import apply_corrections
import build_promo_performance
import load_events
import load_order_lines
import load_reference
import maintain_tables
import reconcile
import settings
import tables

# (stage name, function, what it does in a one-month run):
# - "month": processes only that month (the loads), or only what that month can change
#   (reconcile checks that month's event ids; the report rebuilds the promotions whose
#   hours or baseline hours touch the month).
# - "full": always runs in full. Reference tables are small and have no months, and the
#   corrections must follow any reload of order lines.
# - "skip": not run in a month run. Maintenance only tidies files; the next full run does it.
# Maintenance runs last, so it can never hold up the numbers.
STAGES = [
    ("load_reference", load_reference.run, "full"),
    ("load_order_lines", load_order_lines.run, "month"),
    ("apply_corrections", apply_corrections.run, "full"),
    ("load_events", load_events.run, "month"),
    ("reconcile", reconcile.run, "month"),
    ("build_promo_performance", build_promo_performance.run, "month"),
    ("maintain_tables", maintain_tables.run, "skip"),
]
STAGE_NAMES = [name for name, _, _ in STAGES]
# A failed reconcile means a table is wrong, not reconcile itself: rerunning reconcile
# alone would fail again. Each check points to the stage that wrote what it checks.
RECONCILE_RESTART = "the stage that wrote the data each failed check names (runbooks/recovery.md, section 8)"


def stop_on_sigterm(signum, frame) -> None:
    """Turn a plain kill (SIGTERM) into a normal exit, so the run lock is released on the way out.

    Without this, Python stops at once on SIGTERM and the finally block in run() never runs.
    Only a kill -9 or a power cut can leave the lock behind (runbooks/recovery.md, section 6).
    """
    raise SystemExit(128 + signum)


def stage_range(from_stage: str | None, to_stage: str | None) -> tuple[int, int]:
    """Positions in STAGES of the first and last stage to run."""
    first = STAGE_NAMES.index(from_stage) if from_stage else 0
    last = STAGE_NAMES.index(to_stage) if to_stage else len(STAGES) - 1
    if first > last:
        raise ValueError(f"--from-stage {from_stage} comes after --to-stage {to_stage}.")
    return first, last


@dataclass(frozen=True)
class RunContext:
    """What every run_log row of one run shares."""

    run_id: str
    dataset: str
    month: str | None


def log_stage(
    spark,
    run: RunContext,
    stage_no: int,
    stage: str,
    status: str,
    started: datetime,
    finished: datetime | None = None,
    counts: dict | None = None,
    error: str | None = None,
) -> None:
    """Append one stage's result to the run log."""
    seconds = (finished - started).total_seconds() if finished else None
    row = [(run.run_id, stage_no, stage, run.dataset, run.month, status, started, finished, seconds, counts, error)]
    spark.createDataFrame(row, spark.table(settings.RUN_LOG_TABLE).schema).writeTo(settings.RUN_LOG_TABLE).append()


MAX_ERROR_CHARS = 500  # enough for the cause; the full trace is printed in the terminal


def short_error(error: Exception) -> str:
    """The error type and its first lines, without the Java stack trace, for the run log."""
    lines = [line.strip() for line in str(error).splitlines()]
    skip = ("at ", "...", "Suppressed:")
    message = " ".join(line for line in lines if line and not line.startswith(skip))
    return f"{type(error).__name__}: {message}"[:MAX_ERROR_CHARS]


def run(
    spark, dataset: str, month: str | None = None, from_stage: str | None = None, to_stage: str | None = None
) -> bool:
    """Run the stages in order, holding the run lock. Returns True if every stage that ran succeeded."""
    settings.source_path(dataset)  # stops early on an unknown dataset
    if month:
        settings.check_month(month)
    first, last = stage_range(from_stage, to_stage)
    run_ctx = RunContext(datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ"), dataset, month)
    settings.acquire_run_lock(f"run {run_ctx.run_id}, dataset {dataset}, month {month or 'all'}, process {os.getpid()}")
    try:
        tables.ensure_tables(spark)
        return run_stages(spark, run_ctx, first, last)
    finally:
        settings.release_run_lock()


def record_without_spark(run: RunContext, stage: str, status: str, when: datetime) -> None:
    """Add one line for a stop or failure that run_log could not take, because Spark had already stopped.

    If the file cannot be written either, the line is printed instead, so the stop or
    failure itself is never replaced by a file error.
    """
    line = (
        f"{when:%Y-%m-%d %H:%M:%S} UTC run {run.run_id} ({run.dataset}, {run.month or 'all months'}): "
        f"{status} in {stage}"
    )
    try:
        with open(settings.STOPPED_RUNS_FILE, "a", encoding="utf-8") as handle:
            handle.write(line + "\n")
    except OSError as error:
        print(f"Could not write to {settings.STOPPED_RUNS_FILE} ({error}). The run log line was: {line}")
        return
    print(f"Spark had already stopped, so this was written to {settings.STOPPED_RUNS_FILE}, not run_log: {line}")


def log_or_record(spark, run: RunContext, stage_no: int, stage: str, status: str, started: datetime, **row) -> bool:
    """Log a stop or failure to run_log, or to STOPPED_RUNS_FILE if Spark is gone. True if run_log took it."""
    try:
        log_stage(spark, run, stage_no, stage, status=status, started=started, **row)
    except Exception:  # noqa: BLE001 - Spark may already be gone; recording the outcome matters more
        record_without_spark(run, stage, status, row.get("finished") or started)
        return False
    return True


def run_stages(spark, run: RunContext, first: int, last: int) -> bool:
    """The stages from position first to last, logged one by one. Called by run() once it holds the run lock."""
    print(
        f"Run {run.run_id}: dataset {run.dataset}, {f'month {run.month}' if run.month else 'all months'}, "
        f"stages {', '.join(STAGE_NAMES[first : last + 1])}"
    )

    for position, (stage, job, in_month_run) in enumerate(STAGES):
        stage_no = position + 1  # run_log numbers stages from 1
        now = datetime.now(UTC)
        if position < first:
            log_stage(spark, run, stage_no, stage, status="skipped (--from-stage)", started=now)
            continue
        if position > last:
            log_stage(spark, run, stage_no, stage, status="skipped (--to-stage)", started=now)
            continue
        if run.month and in_month_run == "skip":
            log_stage(spark, run, stage_no, stage, status="skipped (month run)", started=now)
            print(f"Stage {stage} skipped: not part of a one-month run.")
            continue

        try:
            month_only = run.month and in_month_run == "month"
            counts = job(spark, run.dataset, run.month) if month_only else job(spark, run.dataset)
        except (KeyboardInterrupt, SystemExit) as stop:
            # Ctrl+C, or a plain kill turned into SystemExit: record where the run stopped. If the
            # same Ctrl+C also stopped Spark, the stop goes to STOPPED_RUNS_FILE instead; the lock
            # is still released by run().
            how = "Ctrl+C" if isinstance(stop, KeyboardInterrupt) else "killed"
            log_or_record(spark, run, stage_no, stage, f"stopped ({how})", now, finished=datetime.now(UTC))
            print(f"Stopped during {stage}. Restart with --from-stage {stage} (runbooks/recovery.md, section 7).")
            raise
        except Exception as error:  # noqa: BLE001 - any failure must stop the run and be logged, whatever its type
            traceback.print_exc()
            finished = datetime.now(UTC)
            # Spark itself may have died (an out-of-memory kill); then the failure goes to the file.
            if log_or_record(spark, run, stage_no, stage, "failed", now, finished=finished, error=short_error(error)):
                for later in range(position + 1, len(STAGES)):
                    status = "skipped (--to-stage)" if later > last else "not run (earlier stage failed)"
                    log_stage(spark, run, later + 1, STAGE_NAMES[later], status=status, started=now)
            restart = RECONCILE_RESTART if stage == "reconcile" else stage
            print(
                f"Stage {stage} failed after {(finished - now).total_seconds():.0f}s. Later stages not run. "
                f"Fix the cause, then rerun with --from-stage {restart}."
            )
            return False

        finished = datetime.now(UTC)
        counts = {name: int(value) for name, value in counts.items()}
        log_stage(spark, run, stage_no, stage, status="succeeded", started=now, finished=finished, counts=counts)
        print(f"Stage {stage} succeeded in {(finished - now).total_seconds():.0f}s: {counts}")

    stopped_early = f" (stopped after {STAGE_NAMES[last]}, --to-stage)" if last < len(STAGES) - 1 else ""
    print(f"Run {run.run_id} finished: every stage succeeded{stopped_early}.")
    return True


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the Kloud Kart pipeline.")
    parser.add_argument("--dataset", choices=settings.DATASETS, default="history")
    parser.add_argument("--month", help="Reprocess one month only, for example 2025-11.")
    parser.add_argument("--from-stage", choices=STAGE_NAMES, help="Start from this stage, after fixing a failure.")
    parser.add_argument("--to-stage", choices=STAGE_NAMES, help="Stop after this stage.")
    args = parser.parse_args()
    stage_range(args.from_stage, args.to_stage)  # refuse a wrong range before starting Spark

    signal.signal(signal.SIGTERM, stop_on_sigterm)
    spark = settings.get_spark("run_pipeline")
    try:
        succeeded = run(spark, args.dataset, args.month, args.from_stage, args.to_stage)
    finally:
        spark.stop()
    sys.exit(0 if succeeded else 1)
