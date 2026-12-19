# ADR-006: Spark is justified, on one machine; a cluster is not

**Status:** accepted

**Date:** 15 December 2026

**Decision owner:** Irene Djagbley Abbey, data engineer

## Context

Does this job need distributed processing at today's volume, and at three times today's volume? What was the cheaper alternative, and how did it do?

### Today's volume, measured

- 2.16 GB of compressed Parquet in 9,255 files, 9,199 of them clickstream files (data_findings.md, finding 13).
- 107,923,388 event rows and 5,310,290 order lines over 24 months.

### Size, engine, time and machine

All measured (docs/runtime_report.md). The Spark figures are in `docs/evidence/run_log_final.md`; the Pandas figures were read from the terminal on 14 December and not stored:

- **2% of the history, Pandas, 33 s,** 2 CPUs and 2 GB. Finished, with the wrong answer (data_findings.md).
- **3%, Pandas, killed after 96 s,** 2 CPUs and 2 GB. Out of memory.
- **100%, Pandas, killed,** 2 CPUs and 2 GB. Out of memory before printing a line.
- **2%, Spark (whole pipeline, all checks), 3 min 47 s,** 4 CPUs and 6 GB, one machine.
- **100%, Spark, 15 min 23 s to rebuild the curated history,** 20 to 22 minutes for a whole run with the checks and the report, 4 CPUs and 6 GB, one machine. Peak memory 5.92 GiB; all 4 CPUs busy throughout.
- **One month (November 2025), Spark, 2 min 15 s to rebuild the month,** 2 min 53 s to 3 min 7 s for the whole month run.

## Decision

Keep Spark, run in local mode on one machine, as it is now. Do not move to a cluster.

The cheaper alternative actually run was the analyst's Pandas script. It fails for a structural reason, not a tuning one: it loads every file into memory at once, so its memory grows with the data and it dies at 3%. Giving it the Spark container's 6 GB would only move the failure to somewhere under 10%. What the job needs is an engine that reads the data in pieces and spills to disk when memory runs out. Spark does that, and it also gives the table format (Iceberg) its commits, history and MERGE.

What the job does not need today is more than one machine. Everything above ran on a single 4-CPU container, and the CPUs, not the memory, set the time.

## Alternatives considered

- **Pandas with more memory.** Rejected: memory grows with the data, so it buys a few per cent, not the full history.
- **A single-machine engine that also reads in pieces, such as DuckDB or Polars.** Possibly faster than Spark here, and cheaper to run. Not chosen, but also not measured, so no claim is made either way. It would also need a replacement for Iceberg's MERGE and table history, which the corrections and the recovery depend on. It is the first alternative to measure if the job's cost ever matters.
- **A cluster now.** Rejected: more cost and more to operate, for a job that fits on one machine today.

## Consequences

- About 20 minutes of a 4-CPU machine for every full run (15 for the rebuild, 5 for the checks and the report), and Spark's start-up and Java overhead even for small runs (the 2% copy takes almost 4 minutes, against Pandas' 33 seconds).
- More to understand and operate than a single script: a container, a catalog, table maintenance and a runbook.
- **If this is wrong** (the history grows faster than expected), the first sign will be the full rebuild time in `run_log` creeping past 20 minutes. Moving to a bigger machine needs no code change.

## What this survives

### At three times today's volume

The work is limited by CPU and grows roughly in line with the rows, so on this machine:

- A full rebuild would take about 45 minutes, and a whole run about an hour, missing the 20-minute target.
- One month would take about 7 minutes to rebuild.
- Memory would not grow in the same way: Spark's memory is set by its configuration, not by the data, and it spills the rest to disk. Disk would then be the limit to check.

### Flip point

- **On this 4-CPU machine, the rebuild takes about 15 to 17 minutes at today's volume, and a whole run with the checks 20 to 22,** so there is little room for growth: about a third more data would take the rebuild past 20 minutes. The first fix is a bigger single machine: with 16 CPUs, the same code would rebuild about 4 to 5 times today's volume within 20 minutes, assuming the work keeps spreading evenly, as it does now.
- **A cluster becomes worth its cost when the largest single machine available cannot meet the window, or the data no longer fits on one machine's disk.** By the estimate above that is somewhere beyond 4 times today's volume, and it has not been measured.
- The pipeline needs no rewrite for either step: the same Spark code runs on a bigger machine or a cluster.
