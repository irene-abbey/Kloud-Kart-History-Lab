# Measurement report: Kloud Kart history pipeline

## Target

From the brief, on the lab machine as supplied (Spark container pinned to 4 CPUs and 6 GB, no swap):

- A full rebuild of the curated history in under 20 minutes.
- One month reprocessed in under 3 minutes.

**What is timed against these targets:** the rebuild is the four stages that write the curated history: `load_reference`, `load_order_lines`, `apply_corrections` and `load_events` (`run_pipeline.py --to-stage load_events`). The stages after them are timed and reported too, separately: `reconcile` checks the rebuilt tables against the raw files, `build_promo_performance` builds the report from them, and `maintain_tables` tidies files. A normal run does all seven, every time; nothing is skipped to meet a target.
- The analyst's Pandas script measured first, as the baseline, in its own container pinned to 2 CPUs and 2 GB.

## Method

All Spark runs below are on the lab machine, in the Spark container pinned to 4 CPUs and 6 GB (Spark 4.1, Iceberg 1.11, local mode). The Pandas baseline ran in its own container pinned to 2 CPUs and 2 GB, as the brief sets. Every Spark run's stage times come from the pipeline's `run_log` table; memory and CPU from `docker stats`, read every 5 seconds; inside a stage, from the Spark event log (`/home/jovyan/lake/spark-events`, opened in the history server).

The final timings (18 and 19 December) are wall-clock time from `time spark-submit ...`, so Spark's start-up is included. Before each, any notebook kernel was shut down and `pgrep` confirmed no other Spark program was running (see the out-of-memory post-mortem), and other programs on the laptop were closed. A cold run is the first after the laptop or Docker Desktop started; warm runs follow straight after.

Each Spark run is identified by its `run_id` (its start time in UTC), so every figure below can be found again in `run_log`. The `run_log` table lives in the lake, outside the repository, so the rows of the final runs are exported to `docs/evidence/run_log_final.md`. The Pandas timings and the `docker stats` readings were read from the terminal at the time and are not stored. Each tuning step was measured with a full run on the whole history. Step 1 changed three things in one run, so its effects are separated stage by stage (each change touched a different stage); the counts of every run were checked by the `reconcile` stage, so a faster run that changed a result would have failed.

## Results

- **Full rebuild of the curated history: met.** 15 min 23 s in the timed rebuild (run `20261219T141547Z`). The same four stages took about 15 min 40 s to 16 min 50 s inside the five full runs of 19 December, including the run on the final commit (stage times plus about 20 s of start-up). The two misses were both on the busy afternoon of 18 December, about 23 min 50 s and 23 min (see the final timings below).
- **One month reprocessed: met.** 2 min 15 s in the timed month rebuild (`20261219T143628Z`); about 2 min 10 s and 2 min 25 s inside the two month runs.
- **A whole run, with the checks and the report:** 20 min 6 s to 22 min 7 s for the full history (median of the three warm runs on `543cd18`, 21 min 30 s; the final-commit run, 20 min 41 s, was warm, after the dev checks), and 2 min 49 s to 3 min 7 s for one month. The checks and the report add 5 min 13 s to a full run and 1 min 8 s to a month run.
- **Peak memory:** 5.92 GiB of the 6 GiB limit, near the end of the first full run (14 December); 5.48 GiB ten minutes into `load_events` on 19 December. CPU: 300 to 400% (all 4 CPUs) for almost all of `load_events`.

### Timed runs (code `543cd18`, 18 and 19 December), then the final commit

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

On the final commit, `8443193`, after the last code changes:

- **`20261219T185113Z`, full run:** 6 / 77 / 23 / 826 / 171 / 106 / 21. **20 min 41 s**; the four rebuild stages 932 s.
- **`20261219T191158Z`, one month:** 6 / 35 / 23 / 47 / 16 / 27. **2 min 49 s**, under 3 minutes for the whole month run.

Every complete run gave the same counts (5,089,479 order lines, 107,493,310 events, 1,884 corrections applied, 74 promotions), and `reconcile` passed each time. A run of 18 December (`20261218T143847Z`) was killed for running out of memory, because a notebook's Spark session was holding 2.42 GB in the same container; it is left out of the timings and described in `postmortems/2026-12-18-out-of-memory-kill.md`.

### The baseline: Adwoa's Pandas script

`analyst_promo_report.py`, run unchanged on copies of the history at four scales, in the 2-CPU, 2-GB container:

- **2%:** finished in 33 s, peak memory at least 1.09 GiB.
- **3%:** killed by the system for running out of memory (exit code 137) after 96 s.
- **5%:** killed (137) after 65 s.
- **100%:** killed (137); last memory reading 1.89 GiB of 2 GiB, before it printed a line.

The script loads every file into memory at once, so its memory grows with the data. The largest scale it survives is 2%; at that rate the full history would need roughly 50 GB or more. Even where it runs, its answer is wrong (data_findings.md): it counts November 2025 twice, sees no views or cart adds after July 2025, and counts pending and returned orders as revenue.

### Tuning runs (14 and 15 December, earlier code)

Stage times in seconds: load_reference / load_order_lines / apply_corrections / load_events / reconcile / build_promo_performance / maintain_tables.

1. **`20261214T145519Z`, before tuning:** 5 / 73 / 23 / 945 / 207 / 96 / 18. **Total 1,367 s (22 min 47 s).** Peak memory 5.92 GiB.
2. **`20261214T153351Z`, tuning step 1:** 7 / 81 / 22 / 955 / 150 / 125 / 54. **Total 1,394 s (23 min 14 s).**
3. **`20261214T161152Z`, tuning step 2:** 7 / 75 / 23 / 845 / 220, then stopped during the promotion report when the machine was closed (see Evidence from a stopped run, below).
4. **`20261215T073246Z`, tuning step 2, complete:** 10 / 102 / 21 / 842 / 140 / 89 / 14. **Total 1,218 s (20 min 18 s).** First run after the machine started, so every file came from disk.

Every run produced the same counts: 5,089,479 order lines, 107,493,310 events, 1,884 corrections applied, 74 promotions, and `reconcile` passed each time.

### One month, before the month-run change (15 December)

Run `20261215T082743Z`, `--month 2025-11`: 6 / 34 / 25 / 74 / 166 / 110 / 13 s, 7 min 19 s in total.

- The month itself is reprocessed in 1 min 48 s: only November's order lines (441,589 raw rows across both exports) and only the event folders that can hold November events (4,670,547 events) are read.
- Afterwards `reconcile` found the full-history counts unchanged (5,310,290 order lines, 107,923,388 events accounted for), so the month was replaced exactly, with nothing doubled or lost elsewhere.
- The other 5 min 30 s is `reconcile` (166 s) and the promotion report (110 s) on the whole history, and the corrections (25 s). They run in full on purpose: a month's change can move any baseline within 4 weeks of it, and the checks are worth more than the minutes. Limiting `reconcile` to the reprocessed month would bring a month run to about 5 min; meeting 3 min for the whole run would also need the report to rebuild only the promotions within 4 weeks of the month.

Both were then done: a month run now checks only that month's event ids in `reconcile` (every other check still covers the whole history) and rebuilds only the promotions whose hours or baseline hours touch the month (7 for November). The whole month run went from 7 min 19 s to 2 min 49 s to 3 min 7 s (final timings above), and two month runs in a row left `promo_performance` exactly as the full run built it (`postmortems/2026-12-19-drill-3-same-month-twice.md`).

### Evidence from a stopped run

Run 3 was stopped part way through, with the machine shut down during `build_promo_performance`. Following the runbook the next morning:

- The run log showed 5 stages succeeded and nothing for stage 6, so it stopped in stage 6.
- `remove_orphan_files.py` found 0 leftover files in `promo_performance`, `events` and `order_lines`: the stopped stage had not started writing, and nothing half-written was ever visible.
- The next full run rebuilt everything and `reconcile` passed.

## Before / after

### Where the time went before tuning

From the event log of run 1. `load_events` took 945 of the 1,367 s:

- Listing the 9,199 event file paths: 37 s.
- Finding repeated event ids (grouping 108 million ids): 121 s.
- Collecting the rejected rows (reading everything again, joining, ranking the repeats): 190 s plus 58 s.
- Writing the table: reading everything a third time (119 s), shuffling all rows so each month is written by one task (219 s, 7.2 GB moved), and writing 24 month files (146 s).

Every stage's time was close to its total task time divided by 4: the 4 CPUs were busy throughout, and the work was spread evenly enough. The problem was the amount of work, not idle CPUs or one slow task, so the tuning had to remove work, not add parallelism.

### Tuning, one change at a time

**Step 1 (run 2): three changes.**

- *Write events without the shuffle* (Iceberg `distribution-mode=none`, fanout writer). Expected: about 3 to 4 min saved. Result: no saving in `load_events` (955 s), because the writing work moved into the reading tasks. It also wrote 1,197 files instead of 24, which made the promotion report slower (125 s, was 96) and maintenance slower (54 s, was 18). **Reverted.**
- *Count raw rows from Parquet footers in `reconcile`*, instead of a Spark job over 9,199 files. Result: `reconcile` 150 s, was 207. **Kept.**
- *Compact only files under 4 MB* in `maintain_tables`, so maintenance never rewrites the large event files. Kept; it prevents a cost rather than saving one.

**Step 2 (runs 3 and 4): two changes in `load_events`.**

- *Read the event folders, not 9,199 file paths.* A few hundred folders list in seconds.
- *Find repeated ids from the `event_id` column only*, before the quality checks, so Spark reads one column for that step instead of all of them.
- Result: `load_events` 842 to 845 s in two runs, from 945: **about 100 s saved.** On the 2% dev copy, the same changes took a one-month `load_events` from 40 s to 12 s.

**Next step, not taken:** keep the read events on disk between the three uses, so the raw files are read once instead of three times. Estimated saving 2 to 3 min. Not taken because memory already peaked at 5.92 of 6 GiB, and it needs disk space this machine may not have; it would need its own measured run before it could be trusted.

### Summary of the change

- Whole run, all seven stages: 22 min 47 s before and 20 min 18 s after, one run each. That is a single-run comparison: with the run-to-run variation in Caveats, it shows the direction of the change and the stage it came from (`load_events`), not an exact saving. The final timings above give the range on the final code.
- `load_events`: 945 s before, 842 to 845 s after.
- `reconcile`: 207 s before, 140 s after, one run each; on the final code it took 148 to 210 s (final timings above).
- One month's loads: 1 min 48 s after (not measured before tuning on the full history; on the 2% dev copy, 40 s before and 12 s after).

## Caveats

- The same stage varies between runs with no code change: load_order_lines 77 to 148 s and reconcile 148 to 210 s across the seven full runs of 18 and 19 December. The likely causes are other programs on the laptop and whether the files were still in memory from the previous run; neither could be fully controlled on a laptop. Any change smaller than that is not measurable with one run.
- The rebuild meets its target with 3 to 4.5 minutes to spare on a quiet laptop, but not on a busy one: on 18 December the same stage code (commit `1b0f97a`; `543cd18` added only `--to-stage` and the reconcile restart hint) took about 23 to 24 minutes for the rebuild and 28 to 30 minutes for a whole run. The targets hold on a machine that is not doing other heavy work.
- A whole run, with the checks and the report, does not meet 20 minutes (20 min 6 s to 22 min 7 s), and a whole month run is at the edge of 3 minutes (2 min 49 s to 3 min 7 s). The checks are kept in every run on purpose; they are timed separately because they verify the rebuild rather than rebuild anything.
- Peak memory was 5.92 GiB of 6 GiB. Spark spills to disk rather than failing, and `docker stats` also counts recently read files kept in memory, so this overstates what Spark needed; but there is little room for any change that holds more in memory.
- Pandas and Spark are not answering exactly the same question, and the comparison should not pretend they are. Pandas answers Adwoa's question with her definitions, on raw data, in one script. The Spark pipeline answers it with corrected data and also checks every row, keeps every rejected row and keeps table history. At 2%, Pandas took 33 s; the whole Spark pipeline on the 2% copy took 3 min 47 s, doing far more work. What matters for the decision is the full history: Pandas cannot finish it at all on its machine, and Spark rebuilds it in about 15 minutes (20 to 22 with every check) with three times the memory and twice the CPUs.

## Next steps

- **Read the raw events once, not three times.** `load_events` reads them to count rows, to find repeated ids and to write the table (see Where the time went before tuning). Keeping the read rows on local disk between the three uses would save an estimated 2 to 3 minutes of every full run. Not done: memory is near its limit and it needs a measured run of its own.
- **In a one-month run, apply only that month's corrections.** `apply_corrections` reapplies all 1,884 corrections every time (23 to 28 s), though a month reload only needs the ones for its order lines. Estimated saving about 20 s a month run. Not done before submission: it changes how `applied_corrections` and `reconcile` count corrections in a month run, which needs its own tests.
