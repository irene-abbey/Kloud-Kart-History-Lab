# ADR-005: No distributed processing, at today's volume or at three times it; Spark on one machine, for the tables

**Status:** accepted; revised on 20 December 2026 with a second single-machine alternative, DuckDB, actually run

**Date:** 15 December 2026

**Decision owner:** Irene Djagbley Abbey, data engineer

## Context

Does this job need distributed processing at today's volume, and at three times it? What was the cheaper alternative, and how did it do? Today's volume: 2.16 GB of compressed Parquet in 9,255 files (9,229 of them clickstream), 107,923,388 event rows and 5,310,290 order lines over 24 months (data_findings.md, finding 13).

### What was measured

Every run is in the 4-CPU, 6 GB Spark container or the analyst's 2-CPU, 2 GB container, as the brief sets (docs/runtime_report.md).

- **Pandas, Adwoa's script, 2 GB:** finished at 2% of the history in 34.1 s, with memory readings up to 1.11 GiB; killed for running out of memory at 3% (after 31.6 s), 5% (41.1 s, last reading 1.995 GiB) and 100% (23.1 s), measured on 20 December (`docs/evidence/pandas_*.txt` and `pandas_baseline_stats_2026-12-20.txt`).
- **DuckDB 1.4.0, the same 2 GB container, memory limit 1 GB** (`docs/evidence/duckdb_results.md`, `work/experiments/duckdb_alternative.py`):
  - Adwoa's report done properly (both platforms' names, repeats once, latest export, delivered revenue), today's volume: **172 s**, all 74 promotions. At three times the volume: **failed, out of memory** after 5 s inside its 1 GB limit, although a spill folder was set.
  - Cleaning every event and writing it as Parquet, the heaviest part of the rebuild: **224 s** for 107,493,310 events at today's volume, **673 s** for 322,479,930 at three times; highest memory the process had used by the end of each job, 1.69 GB after the first and 1.86 GB after the second. The four jobs ran one after another in one process, and this reading (`ru_maxrss`) only ever rises, so each figure is the highest up to that point, not that job's own peak.
  - A first attempt with a 1.5 GB limit was killed by the container at today's volume: the limit has to leave room for everything outside it.
- **Spark, the pipeline, 6 GB:** the curated history rebuilt in 16 min 11 s to 17 min 35 s (five runs; wall-clock time less the stages after the rebuild) and a whole run with every check in 19 min 41 s to 21 min 47 s; one month rebuilt in 2 min 7 s to 2 min 42 s, and a whole month run in 2 min 53 s to 3 min 23 s (final runs, `docs/evidence/final_runs.txt` and `final_commit_runs.txt`).

The DuckDB jobs do less than the pipeline: no Finance corrections, no reseller rule, no rejected rows kept, no checks, no schema contract on the raw files, and no table with versions. Against `promo_performance` (`docs/evidence/duckdb_vs_pipeline.txt`): the views are identical, 5,548,101 in both, so the two clean the events the same way. DuckDB counted 174,414 orders and GHS 341.1 million delivered; the pipeline has 193,878 orders and GHS 244.1 million without the reseller account, and 194,720 orders and GHS 378.0 million with it added back. DuckDB is lower, probably because it times orders by `order_ts`, which is an hour late for app orders from March 2025 to April 2026 (data_findings.md, finding 5), so part of each sale's app orders falls outside its window; the pipeline times a sale by the purchase event (ADR-001). Finance's corrections move the pipeline's figure by only GHS 0.3 million. How the GHS 36.9 million gap splits between these was not measured. The times compare engines, not finished products.

## Decision

- **No distributed processing.** Nothing measured needs more than one machine, today or at three times the volume.
- **Keep Spark, in local mode on one machine.** Not because of the data's size: DuckDB on the analyst's laptop cleans the events faster than Spark's whole `load_events` stage. Spark is kept because the curated history has to be Iceberg tables with what the brief requires of them, and Spark is the engine that supports all of it: corrections applied by MERGE, before and after shown by time travel, the mid-lab column and partition changes made on the existing tables, compaction, snapshot expiry and orphan clean-up, and one commit per table write, so a stopped run leaves nothing half-written (ADR-003, ADR-004).
- **The cheaper alternative would have been DuckDB on the existing laptop,** for Adwoa's report at today's volume, with Parquet files instead of tables. It would answer this quarter's question; it would not give Finance an auditable before and after, a safe one-month rerun or a recovery that the drills could test.

## Alternatives considered

- **Pandas with more memory.** Rejected: it loads everything at once, so its memory grows with the data; 6 GB would move the failure from 3% to somewhere under 10%.
- **DuckDB as the whole pipeline.** Rejected for now, though it is the strongest alternative measured: it would need a replacement for Iceberg's MERGE, history and maintenance, and its report ran out of memory at three times the volume in 2 GB. Worth revisiting if the table needs could be met another way.
- **A cluster.** Rejected: more cost and more to operate, for a job that fits on one machine with room for growth.

## Consequences

- About 21 minutes of a 4-CPU machine for every full run, and Spark's start-up and Java overhead even for small runs (the 2% copy takes about 4 minutes).
- More to understand and operate than a single script: a container, a catalog, table maintenance and a runbook.
- **If this is wrong** (the history grows faster than expected), the first sign is the rebuild time in `run_log` creeping towards 20 minutes. Moving to a bigger machine needs no code change.

## What this survives

### At three times today's volume

- **DuckDB, measured:** cleaning the events takes 673 s on the 2 GB laptop; the report runs out of memory there. A machine with more memory might run it; that was not tested.
- **Spark, estimated:** the work is limited by CPU and grows roughly in line with the rows (all 4 CPUs busy through `load_events`; docs/runtime_report.md), so on this machine a rebuild would take about three times as long, missing 20 minutes. Spark's memory is set by its configuration, not the data, and it spills the rest to disk, so disk, not memory, is the limit to check.

### Flip point

- **A bigger single machine first:** with 16 CPUs, the same code would rebuild about 4 to 5 times today's volume within 20 minutes, if the work keeps spreading evenly over the CPUs, as it does now (ADR-006).
- **A cluster becomes worth its cost when the largest single machine available cannot meet the window,** or the data no longer fits on one machine's disk: by the estimate above, somewhere beyond 4 to 5 times today's volume. Not measured.
- The pipeline needs no rewrite for either step: the same Spark code runs on a bigger machine or a cluster.
