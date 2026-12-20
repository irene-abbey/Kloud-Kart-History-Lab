# Measurement report: Kloud Kart history pipeline

## Target

From the brief, on the lab machine as supplied (Spark container pinned to 4 CPUs and 6 GB, no swap):

- A full rebuild of the curated history in under 20 minutes.
- One month reprocessed in under 3 minutes.
- The analyst's Pandas script measured first, as the baseline, in its own container pinned to 2 CPUs and 2 GB.

**What is timed against these targets:** the rebuild is the four stages that write the curated history: `load_reference`, `load_order_lines`, `apply_corrections` and `load_events` (`run_pipeline.py --to-stage load_events`). The stages after them are timed and reported too, separately: `reconcile` checks the rebuilt tables against the raw files, `build_promo_performance` builds the report from them, and `maintain_tables` tidies files. A normal run does all seven, every time; nothing is skipped to meet a target.

## Method

All Spark runs below are on the lab machine, in the Spark container pinned to 4 CPUs and 6 GB (Spark 4.1, Iceberg 1.11, local mode). The Pandas baseline ran in its own container pinned to 2 CPUs and 2 GB, as the brief sets. Every Spark run's stage times come from the pipeline's `run_log` table; memory and CPU from `docker stats`, read every 5 seconds; inside a stage, from the Spark event log (`/home/jovyan/lake/spark-events`, opened in the history server).

Timings are wall-clock time from `time spark-submit ...`, so Spark's start-up is included. The final runs (20 December, code `d69b266`) ran back to back from one command (`docs/evidence/final_runs.txt`), the first straight after the containers were restarted. Before each, any notebook kernel was shut down and `pgrep` confirmed no other Spark program was running (see the out-of-memory post-mortem), and other programs on the laptop were closed. A cold run is the first after the laptop or Docker Desktop started; warm runs follow straight after.

Each Spark run is identified by its `run_id` (its start time in UTC), so every figure below can be found again in `run_log`. The `run_log` table lives in the lake, outside the repository, so the rows of every history run are exported to `docs/evidence/` (`run_log_final.md` up to 19 December, `run_log_final_code.md` for the timed code, `d69b266`). The experiments' results are stored there too. Some figures were read from the terminal or the Spark history server and have no evidence file; they are marked *(not stored)* where they appear: the first Pandas timings of 14 December (measured again with evidence on 20 December), the Spark container's `docker stats` memory readings, the tuning runs of 14 and 15 December and the one-month run of 15 December (their stage times are in `run_log`, which was not exported for those dates), the event-log breakdown in Where the time went, and the dev-copy 40 s and 12 s. Each tuning step was measured with a full run on the whole history. Step 1 changed three things in one run, so its effects are separated stage by stage (each change touched a different stage); the counts of every run were checked by the `reconcile` stage, so a faster run that changed a result would have failed.

## Results

Timed on `d69b266` (20 December 2026): one cold and three warm full runs, then three one-month runs. Then one full run and one month run on `5cef1b5`, the last commit timed, which adds the review's checks (the count checks before writing, the stops for unknown values and out-of-range prices, the reseller check). Every stage succeeded and `reconcile` passed in each.

- **Full rebuild of the curated history: met.** 16 min 11 s to 17 min 35 s over the five full runs (on `d69b266`: 16 min 41 s to 17 min 35 s, median of the three warm runs 17 min 25 s; on `5cef1b5`: 16 min 11 s). Target 20 minutes. Worked out for each full run as its wall-clock time minus its last three stages (`reconcile`, the report and maintenance), so Spark's start-up is included: 1,001 s, 1,045 s, 1,021 s and 1,055 s on `d69b266`, and 971 s on `5cef1b5`. The four rebuild stages alone took 956 to 1,037 s.
- **One month reprocessed: met for the rebuild, not for the whole month run.** The rebuild (reloading the month and its corrections) took 2 min 7 s to 2 min 42 s over the four month runs (2 min 42 s on `5cef1b5`). Target 3 minutes. Worked out the same way, as each month run's wall-clock time minus `reconcile` and the report: 140 s, 127 s and 136 s on `d69b266`, and 162 s on `5cef1b5`. On `543cd18`, a month rebuild timed on its own (`--to-stage load_events`) took 2 min 15 s, inside this range.
- **A whole run, with the checks and the report:** 20 min 55 s cold, then 21 min 47 s, 21 min 8 s and 21 min 41 s warm on `d69b266` (median of the warm runs 21 min 41 s), and 19 min 41 s on `5cef1b5`. Over 20 minutes in four runs of five; the checks are kept in every run on purpose.
- **A whole month run:** 3 min 4 s, 2 min 53 s and 3 min 1 s on `d69b266`, and 3 min 23 s on `5cef1b5`. At the edge of 3 minutes, over it in three runs of four.
- **Peak memory:** 5.92 GiB of the 6 GiB limit, near the end of the first full run (14 December); 5.48 GiB ten minutes into `load_events` on 19 December *(both from `docker stats`, not stored)*. CPU: 300 to 400% (all 4 CPUs) for almost all of `load_events`.

### Final runs (code `d69b266`, 20 December)

Stage times in seconds: load_reference / load_order_lines / apply_corrections / load_events / reconcile / build_promo_performance / maintain_tables, then the wall-clock time.

- **`20261220T110740Z`, cold, first run after the containers restarted:** 9 / 90 / 22 / 862 / 114 / 119 / 21. **20 min 55 s.**
- **`20261220T112836Z`, warm:** 9 / 95 / 22 / 900 / 118 / 125 / 19. **21 min 47 s.**
- **`20261220T115022Z`, warm:** 10 / 90 / 24 / 879 / 108 / 120 / 19. **21 min 8 s.**
- **`20261220T121130Z`, warm:** 9 / 94 / 23 / 911 / 110 / 118 / 18. **21 min 41 s.**
- **One month, November 2025:** `20261220T123310Z` 9 / 36 / 21 / 59 / 15 / 29, **3 min 4 s**; `20261220T123612Z` 8 / 35 / 21 / 48 / 16 / 30, **2 min 53 s**; `20261220T123905Z` 8 / 34 / 22 / 58 / 16 / 29, **3 min 1 s**. Maintenance is skipped in a month run.
- **On `5cef1b5`, the last commit timed as a series:** full run `20261220T202019Z` 7 / 126 / 29 / 794 / 103 / 90 / 17, **19 min 41 s** (rebuild 971 s, 16 min 11 s); one month `20261220T204002Z` 8 / 44 / 37 / 57 / 17 / 24, **3 min 23 s** (rebuild 162 s, 2 min 42 s). The new checks stopped neither (`docs/evidence/final_commit_runs.txt`).
- **On `eafe0b8`, the submitted code (a check, not a timing series):** full run `20261220T221932Z` 7 / 102 / 29 / 891 / 114 / 100 / 21, wall clock 21 min 19 s, rebuild 1,029 s (17 min 9 s); month run `20261220T224057Z` 10 / 42 / 37 / 49 / 24 / 36, wall clock 3 min 36 s, rebuild 138 s (2 min 18 s). Both within the ranges above; the whole month run again over 3 minutes (`docs/evidence/head_runs_2026-12-20.txt`).

Every run, including the two on `5cef1b5`, gave the same counts as all earlier runs: 5,089,479 order lines, 107,493,310 events, 1,884 corrections applied, 74 promotions.

**Against the earlier final runs** (below, on `543cd18`, before the mid-lab change and tuning step 3), the whole run did not change measurably: warm median 21 min 41 s against 21 min 30 s. Two changes cancel out: `load_events` takes 862 to 911 s instead of 788 to 854 s, because it now writes 730 day partitions instead of 24 month ones, while `reconcile` takes 108 to 118 s instead of 148 to 210 s.

### Earlier timed runs (18 December on `1b0f97a`, 19 December on `543cd18` and `8443193`), before the mid-lab change

Stage times in seconds: load_reference / load_order_lines / apply_corrections / load_events / reconcile / build_promo_performance / maintain_tables, then the wall-clock time.

- **`20261218T152542Z`, cold, after Docker Desktop restarted on a working afternoon:** 9 / 125 / 33 / 1,240 / 210 / 150 / 20. **30 min 6 s.** Every stage was about 1.5 times slower than on 19 December, so the machine, not the code, set this time.
- **`20261218T155658Z`, warm, straight after, the same afternoon:** 10 / 148 / 34 / 1,168 / 199 / 99 / 14. **About 28 minutes** from its stage times (its wall-clock time was not captured). Slower than every run of 19 December for the same reason.
- **`20261218T162515Z`, stopped at closing time:** load_reference 6, load_order_lines 108, then stopped with Ctrl+C during `apply_corrections`. The run log has no row for the stop, because the same Ctrl+C also stopped Spark, which writing the row needs; the lock was released (no lock file the next morning) and no files were left behind. Not a timing; described in `postmortems/2026-12-18-stopped-at-closing-time.md`.
- **`20261219T114127Z`, cold, first run after the laptop started:** 11 / 94 / 24 / 788 / 152 / 103 / 13. **20 min 6 s.**
- **`20261219T120130Z`, warm:** 7 / 113 / 26 / 841 / 172 / 97 / 14. **21 min 30 s.**
- **`20261219T122300Z`, warm:** 6 / 79 / 25 / 854 / 208 / 116 / 20. **22 min 7 s.**
- **`20261219T124507Z`, warm:** 11 / 105 / 26 / 834 / 148 / 107 / 17. **21 min 7 s.**
- **`20261219T141547Z`, the rebuild alone (`--to-stage load_events`):** 5 / 86 / 23 / 798. **15 min 23 s.** Then **`20261219T143114Z`, `--from-stage reconcile`:** 158 / 116 / 21. **5 min 13 s.**

One month, November 2025:

- **`20261219T130627Z`:** 8 / 37 / 28 / 55 / 16 / 28, maintenance skipped. **3 min 7 s.**
- **`20261219T130935Z`:** 6 / 33 / 23 / 52 / 16 / 27. **2 min 53 s.**
- **`20261219T143628Z`, the month rebuild alone:** 7 / 38 / 23 / 51. **2 min 15 s.** Then **`20261219T143841Z`, `--from-stage reconcile`:** 22 / 30. **1 min 8 s.**

Runs on `8443193` (19 December), the last commit before the mid-lab change:

- **`20261219T185113Z`, full run:** 6 / 77 / 23 / 826 / 171 / 106 / 21. **20 min 41 s**; the four rebuild stages 932 s.
- **`20261219T191158Z`, one month:** 6 / 35 / 23 / 47 / 16 / 27. **2 min 49 s**, under 3 minutes for the whole month run.

Every complete run of 18 and 19 December gave the same counts (5,089,479 order lines, 107,493,310 events, 1,884 corrections applied, 74 promotions), and `reconcile` passed each time. A run of 18 December (`20261218T143847Z`) was killed for running out of memory, because a notebook's Spark session was holding 2.42 GB in the same container; it is left out of the timings and described in `postmortems/2026-12-18-out-of-memory-kill.md`.

### The baseline: Adwoa's Pandas script

`analyst_promo_report.py`, run unchanged on copies of the history at four scales, in the 2-CPU, 2-GB container, on 20 December 2026 (`docker compose --profile baseline run --rm pandas` with `BASELINE_DATASET` set to the copy, one copy at a time, Spark stopped). Each run's output and exit code is in `docs/evidence/pandas_<copy>.txt`; `docker stats` recorded the container's memory every 2 to 3 seconds in `docs/evidence/pandas_baseline_stats_2026-12-20.txt`, so each peak below is the highest reading, a lower bound on the true peak:

- **2% (`dev`):** finished in 34.1 s; highest reading 1.11 GiB.
- **3% (`scale_003`):** killed by the system for running out of memory (exit code 137) after 31.6 s; highest reading 1.62 GiB.
- **5% (`scale_005`):** killed (137) after 41.1 s; highest reading 1.995 GiB of 2 GiB, three seconds before it was killed.
- **100% (`history`):** killed (137) after 23.1 s, before it printed a line; highest reading 1.83 GiB.

Each evidence file starts with Docker's progress lines (`Container ... Creating`), which PowerShell prints as a red `NativeCommandError` because Docker writes them to the error stream; they are not a failure. The exit code on each file's last line is the result.

The same pattern as the first measurement on 14 December (2% in 33 s; 3%, 5% and 100% killed), which was read from the terminal and not stored.

The script loads every file into memory at once, so its memory grows with the data. The largest scale it survives is 2%; at that rate the full history would need roughly 50 GB or more. Even where it runs, its answer is wrong (data_findings.md): it counts November 2025 twice, sees no views or cart adds after July 2025, and counts pending and returned orders as revenue.

### Tuning runs (14 and 15 December, earlier code) *(not stored)*

Stage times in seconds: load_reference / load_order_lines / apply_corrections / load_events / reconcile / build_promo_performance / maintain_tables.

1. **`20261214T145519Z`, before tuning:** 5 / 73 / 23 / 945 / 207 / 96 / 18. **Total 1,367 s (22 min 47 s).** Peak memory 5.92 GiB.
2. **`20261214T153351Z`, tuning step 1:** 7 / 81 / 22 / 955 / 150 / 125 / 54. **Total 1,394 s (23 min 14 s).**
3. **`20261214T161152Z`, tuning step 2:** 7 / 75 / 23 / 845 / 220, then stopped during the promotion report when the machine was closed (see Evidence from a stopped run, below).
4. **`20261215T073246Z`, tuning step 2, complete:** 10 / 102 / 21 / 842 / 140 / 89 / 14. **Total 1,218 s (20 min 18 s).** First run after the machine started, so every file came from disk.

Every run produced the same counts: 5,089,479 order lines, 107,493,310 events, 1,884 corrections applied, 74 promotions, and `reconcile` passed each time.

### One month, before the month-run change (15 December) *(not stored)*

Run `20261215T082743Z`, `--month 2025-11`: 6 / 34 / 25 / 74 / 166 / 110 / 13 s, 7 min 19 s in total.

- The month itself is reprocessed in 1 min 48 s: only November's order lines (441,589 raw rows: both November exports, plus 87 November rows that arrived in the October export) and only the event folders that can hold November events (4,670,547 events) are read.
- Afterwards `reconcile` found the full-history counts unchanged (5,310,290 order lines, 107,923,388 events accounted for), so the month was replaced exactly, with nothing doubled or lost elsewhere.
- The other 5 min 31 s is `reconcile` (166 s) and the promotion report (110 s) on the whole history, the corrections (25 s), `load_reference` (6 s), maintenance (13 s) and about 11 s of Spark start-up. They run in full on purpose: a month's change can move any baseline within 4 weeks of it, and the checks are worth more than the minutes. Limiting `reconcile` to the reprocessed month would bring a month run to about 5 min; meeting 3 min for the whole run would also need the report to rebuild only the promotions within 4 weeks of the month.

Both were then done: a month run now checks only that month's event ids in `reconcile` (every other check still covers the whole history) and rebuilds only the promotions whose hours or baseline hours touch the month (7 for November). The whole month run went from 7 min 19 s to 2 min 49 s to 3 min 7 s on 19 December, and 2 min 53 s to 3 min 23 s on 20 December (Final runs, above), and two month runs in a row left `promo_performance` exactly as the full run built it (`postmortems/2026-12-19-own-drill-same-month-twice.md`).

### Evidence from a stopped run

Run 3 was stopped part way through, with the machine shut down during `build_promo_performance`. Following the runbook the next morning:

- The run log showed 5 stages succeeded and nothing for stage 6, so it stopped in stage 6.
- `remove_orphan_files.py` found 0 leftover files in `promo_performance`, `events` and `order_lines`: the stopped stage had not started writing, and nothing half-written was ever visible.
- The next full run rebuilt everything and `reconcile` passed.

## Before / after

### Where the time went before tuning

From the event log of run 1 *(not stored)*. `load_events` took 945 of the 1,367 s:

- Listing the 9,229 event file paths: 37 s.
- Finding repeated event ids (grouping 108 million ids): 121 s.
- Collecting the rejected rows (reading everything again, joining, ranking the repeats): 190 s plus 58 s.
- Writing the table: reading everything a third time (119 s), shuffling all rows so each month is written by one task (219 s, 7.2 GB moved), and writing 24 month files (146 s).

Every stage's time was close to its total task time divided by 4: the 4 CPUs were busy throughout, and the work was spread evenly enough. The problem was the amount of work, not idle CPUs or one slow task, so the tuning had to remove work, not add parallelism.

### Tuning, one change at a time

**Step 1 (run 2): three changes.**

- *Write events without the shuffle* (Iceberg `distribution-mode=none`, fanout writer). Expected: about 3 to 4 min saved. Result: no saving in `load_events` (955 s), because the writing work moved into the reading tasks. It also wrote 1,197 files instead of 24, which made the promotion report slower (125 s, was 96) and maintenance slower (54 s, was 18). **Reverted.**
- *Count raw rows from Parquet footers in `reconcile`*, instead of a Spark job over 9,229 files. Result: `reconcile` 150 s, was 207. **Kept.**
- *Compact only files under 4 MB* in `maintain_tables`, so maintenance never rewrites the large event files. Kept; it prevents a cost rather than saving one.

**Step 2 (runs 3 and 4): two changes in `load_events`.**

- *Read the event folders, not 9,229 file paths.* A few hundred folders list in seconds.
- *Find repeated ids from the `event_id` column only*, before the quality checks, so Spark reads one column for that step instead of all of them.
- Result: `load_events` 842 to 845 s in two runs, from 945: **about 100 s saved.** On the 2% dev copy, the same changes took a one-month `load_events` from 40 s to 12 s *(not stored)*.

**Next step, not taken:** keep the read events on disk between the three uses, so the raw files are read once instead of three times. Estimated saving 2 to 3 min. Not taken because memory already peaked at 5.92 of 6 GiB, and it needs disk space this machine may not have; it would need its own measured run before it could be trusted.

**Step 3 (20 December): how adaptive execution merges partitions after a shuffle.** Measured on the pipeline's heaviest shuffle, grouping all 107,493,310 events by `event_id` (the repeat detection in `load_events`), twice per setting, with the time, shuffle, spill and task spread taken from the Spark UI (`work/experiments/tuning_experiment.py`, `docs/evidence/tuning_experiments.md`):

- Adaptive execution off, 200 shuffle partitions: 90.0 and 97.1 s; 0.36 to 0.42 GB spilled to disk.
- Off, 16 partitions: 126.0 and 128.7 s; 1.54 to 1.61 GB spilled to disk. Too few partitions for the data.
- Off, 1,000 partitions: 88.4 and 89.9 s; 0.42 GB spilled.
- **On, 200 partitions, Spark's defaults (what the pipeline used): 108.2 and 109.7 s; 1.20 to 1.39 GB spilled.** Adaptive execution merged the 200 partitions into a few of up to 64 MB each, and those spilled.
- On, 1,000 partitions to start: 125.2 and 137.1 s; 1.31 GB spilled.
- On, 200 partitions, no merging: 81.6 and 89.9 s; 0.36 to 0.39 GB spilled.
- **On, 200 partitions, merged up to 16 MB instead of 64 MB: 79.5 and 81.7 s, then 80.4 and 73.6 s in a second pair run straight after to check it (all four in `docs/evidence/tuning_experiments.md`); 0.29 to 0.36 GB spilled. Kept** (`settings.SHUFFLE_PARTITION_TARGET`): about 30 s, more than a quarter, off this shuffle, and adaptive execution still splits a skewed join partition if one appears (ADR-006).

The shuffle wrote about 0.8 GB in every setting; what changed was how much of it each task had to hold, and so the spill. The effect on whole runs is in Final runs, above, together with the mid-lab layout change, which landed at the same time; the shuffle setting's own effect is the controlled comparison above.

### Summary of the change

- Whole run, all seven stages: 22 min 47 s before and 20 min 18 s after, one run each. That is a single-run comparison: with the run-to-run variation in Caveats, it shows the direction of the change and the stage it came from (`load_events`), not an exact saving. The final runs above give the range on the final code.
- `load_events`: 945 s before, 842 to 845 s after.
- `reconcile`: 207 s before, 140 s after, one run each; on 18 and 19 December it took 148 to 210 s, 108 to 118 s on the timed code (`d69b266`) and 103 s on `5cef1b5` (Final runs, above).
- One month's loads: 1 min 48 s after (not measured before tuning on the full history; on the 2% dev copy, 40 s before and 12 s after).

## File layout experiments

From `work/experiments/layout_experiment.py`, run on 20 December after the final runs: one untimed warm-up run, then the median of three timed runs, in `docs/evidence/layout_experiments.md`. Both layouts are read for the same dates: the `events` snapshot in month files from just before the mid-lab change, and the table now, in day files; the decision is ADR-003. Bytes scanned are the compressed size of the columns a query reads in the files it opens, from the Parquet footers, because the Spark UI reports no bytes read for Iceberg tables.

- **Partitioning, one day of Adwoa's new question** (events by day, category and type, 15 October 2025): month files, 25.3 MB scanned, 4,474,988 rows, 1.08 s; day files, 1.0 MB, 224,378 rows, 0.36 s.
- **The last 90 days:** month files, 3 files, 88.2 MB scanned, 16,352,781 rows, 2.77 s; day files, 90 files, 79.0 MB, 16,035,961 rows, 2.48 s. Little gain for 90 days, because three whole months are close to 90 days; the gain is for single days.
- **Compression, one month of events as 4 files:** zstd 75.6 MB, written in 5.5 s, read in 0.74 s; gzip 77.3 MB, 6.7 s, 0.61 s; snappy 104.5 MB, 5.5 s, 0.63 s; uncompressed 191.6 MB, 7.0 s, 0.72 s. The read times are too close to separate the codecs; size and write time decide (ADR-003).
- **File count and size, the same month in zstd:** 64 files of 1.6 MB, 0.82 s; 1,024 of 0.1 MB, 1.93 s and 34 tasks; 4 files of 23.3 MB, median 1.83 s but runs from 1.08 to 2.18 s, so not separated from 64 files.

## Table maintenance, with its effect

- **Compaction:** every full run's `maintain_tables` row in the run log gives the data files before and after; on the four final full runs, 864 data files became 765 in the first and 850 became 765 in each of the others (`docs/evidence/run_log_final_code.md`). Row counts are checked before and after, and maintenance stops if they differ.
- **Snapshot expiry:** the pipeline keeps 30 days, and the oldest snapshot dates from 14 December, so full runs expire nothing yet. To show the effect, expiry was run on the dev copy with `--retention-days 0`, keeping the last 10 versions in each table's current line (only 1 to 3 for the four tables replaced whole by each run, which start a new line each time): 413 snapshots became 47 across the eight tables, 1,571 data files that only old versions used were deleted (905 of them from `promo_performance`), and every table's row count was unchanged (`docs/evidence/expiry_dev.txt`).
- **Orphan clean-up:** after the Drill 1 rehearsal stopped `load_events` during its write on the dev copy, `remove_orphan_files.py` found 23 files (30.2 MB) that no version refers to, deleted them, and found 0 on the next listing (`docs/evidence/orphans_dev.txt`; `postmortems/2026-12-19-drill-1-rehearsal-stopped-mid-write.md`).

## The cheaper single-machine alternative: DuckDB

From `work/experiments/duckdb_alternative.py`, in the analyst's 2-CPU, 2 GB container with DuckDB 1.4.0 limited to 1 GB (`docs/evidence/duckdb_results.md`; the decision is ADR-005):

- Adwoa's report done properly, at today's volume: 172 s, all 74 promotions. At three times the volume: out of memory.
- Cleaning every event into Parquet: 224 s at today's volume (107,493,310 events), 673 s at three times (322,479,930); highest memory the process had used by the end of each job, 1.69 GB after the first and 1.86 GB after the second. The four jobs ran one after another in one process, and this reading (`ru_maxrss`) only ever rises, so each figure is the highest up to that point, not that job's own peak.
- Why the report failed at three times: it stopped after 5 s, unable to fit a block in its 1 GB limit, although a spill folder was set (`temp_directory`). Whether the same report fits with a higher limit on a machine with more memory was not tested.

It does less than the pipeline (no corrections, reseller rule, rejected rows, checks, schema contract or table history), so these compare engines, not finished products. Against `promo_performance` (`docs/evidence/duckdb_vs_pipeline.txt`): the views are identical, 5,548,101 in both, so the two clean the events the same way. DuckDB counted 174,414 orders and GHS 341.1 million delivered; the pipeline has 193,878 orders and GHS 244.1 million without the reseller account, and 194,720 orders and GHS 378.0 million with it added back. DuckDB is lower, probably because it times orders by `order_ts`, which is an hour late for app orders from March 2025 to April 2026 (data_findings.md, finding 5), so part of each sale's app orders falls outside its window; the pipeline times a sale by the purchase event (ADR-001). Finance's corrections move the pipeline's figure by only GHS 0.3 million. How the GHS 36.9 million gap splits between these was not measured. They show that the data's size alone does not need Spark, let alone a cluster.

## Caveats

- The same stage varies between runs with no code change: load_order_lines 77 to 148 s and reconcile 148 to 210 s across the seven full runs of 18 and 19 December; on the timed code (`d69b266`), run back to back on a quiet laptop, load_events still varied from 862 to 911 s, and took 794 s on `5cef1b5`. The likely causes are other programs on the laptop and whether the files were still in memory from the previous run; neither could be fully controlled on a laptop. Any change smaller than that is not measurable with one run.
- The rebuild meets its target with about 2.5 minutes to spare on a quiet laptop (16 min 11 s to 17 min 35 s on 20 December), but not on a busy one: on 18 December the same stage code (commit `1b0f97a`; `543cd18` added only `--to-stage` and the reconcile restart hint) took about 23 to 24 minutes for the rebuild and 28 to 30 minutes for a whole run. The targets hold on a machine that is not doing other heavy work.
- A whole run, with the checks and the report, meets 20 minutes in one run of five (19 min 41 s to 21 min 47 s on 20 December), and a whole month run is at the edge of 3 minutes (2 min 53 s to 3 min 23 s). The checks are kept in every run on purpose; they are timed separately because they verify the rebuild rather than rebuild anything.
- Peak memory was 5.92 GiB of 6 GiB. Spark spills to disk rather than failing, and `docker stats` also counts recently read files kept in memory, so this overstates what Spark needed; but there is little room for any change that holds more in memory.
- Pandas and Spark are not answering exactly the same question, and the comparison should not pretend they are. Pandas answers Adwoa's question with her definitions, on raw data, in one script. The Spark pipeline answers it with corrected data and also checks every row, keeps every rejected row and keeps table history. At 2%, Pandas took 34 s; the whole Spark pipeline on the 2% copy took 3 min 47 s, doing far more work. What matters for the decision is the full history: Pandas cannot finish it at all on its machine, and Spark rebuilds it in about 17 minutes (about 21 with every check) with three times the memory and twice the CPUs.

## Next steps

- **Read the raw events once, not three times.** `load_events` reads them to count rows, to find repeated ids and to write the table (see Where the time went before tuning). Keeping the read rows on local disk between the three uses would save an estimated 2 to 3 minutes of every full run. Not done: memory is near its limit and it needs a measured run of its own. Owner: data engineering (Irene Djagbley Abbey), about 2 days, by 31 January 2027.
- **In a one-month run, apply only that month's corrections.** `apply_corrections` reapplies all 1,884 corrections every time (23 to 28 s), though a month reload only needs the ones for its order lines. Estimated saving about 20 s a month run. Not done before submission: it changes how `applied_corrections` and `reconcile` count corrections in a month run, which needs its own tests. Owner: data engineering (Irene Djagbley Abbey), about 1 day, by 31 January 2027.
