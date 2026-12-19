"""Write the run log rows of chosen runs to a Markdown file, as evidence that stays with the repository.

The run_log table lives in the lake, outside the repository. This copies the stage times and
counts of the runs named, so a reviewer can check the timings in docs/runtime_report.md.
Reads only; writes nothing to the lake.

Run inside the container from ~/work/jobs, then move the file into docs/evidence/:
    spark-submit export_run_log.py --since 2026-12-18 --out /home/jovyan/work/run_log_final.md
"""

import argparse

import settings


def main() -> None:
    parser = argparse.ArgumentParser(description="Export run_log rows to Markdown.")
    parser.add_argument("--since", required=True, help="first day to include, for example 2026-12-18 (UTC)")
    parser.add_argument("--out", required=True, help="the Markdown file to write")
    args = parser.parse_args()

    spark = settings.get_spark("export_run_log")
    rows = spark.sql(
        f"SELECT run_id, stage_no, stage, dataset, month, status, ROUND(seconds) AS seconds, counts, error "
        f"FROM {settings.RUN_LOG_TABLE} WHERE run_id >= '{args.since.replace('-', '')}' ORDER BY run_id, stage_no"
    ).collect()
    lines = [
        "# Run log, exported",
        "",
        f"Rows of `{settings.RUN_LOG_TABLE}` for runs from {args.since} (UTC), written by `export_run_log.py`.",
        "Seconds are each stage's own time; a run's wall-clock time adds Spark's start-up (docs/runtime_report.md).",
    ]
    current = None
    for row in rows:
        if row["run_id"] != current:
            current = row["run_id"]
            lines += ["", f"## {current}: dataset {row['dataset']}, {row['month'] or 'all months'}", ""]
        detail = f", {row['seconds']:.0f} s" if row["seconds"] is not None else ""
        counts = f", {dict(row['counts'])}" if row["counts"] else ""
        error = f", error: {row['error']}" if row["error"] else ""
        lines.append(f"- {row['stage_no']}. {row['stage']}: {row['status']}{detail}{counts}{error}")
    with open(args.out, "w", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")
    print(f"Wrote {len(rows)} rows to {args.out}.")
    spark.stop()


if __name__ == "__main__":
    main()
