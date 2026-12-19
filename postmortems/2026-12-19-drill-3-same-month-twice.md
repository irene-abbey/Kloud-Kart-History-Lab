# Post-mortem: Drill 3, the same month reprocessed twice

**Date of drill:** 19 December 2026
**Kind:** planned drill, on the full history
**Author:** Irene Djagbley Abbey
**Blameless:** this describes what the system and the runbook allowed, not who made a mistake.

## Summary

November 2025 was reprocessed on its own twice in a row, straight after a full run, to show that a one-month run changes only what it should and gives the same result every time. It did: `promo_performance` after both runs was identical to the version the full run built, row for row (74 rows, 0 different, 0 missing). Each month run rebuilt only the 7 promotions whose hours or baseline hours touch November. The runs took 3 min 7 s and 2 min 53 s, either side of the 3-minute target.

## Timeline (UTC)

- **13:05:54** Full run (warm run 3) finished; its last `promo_performance` snapshot is `6756938054610158400`.
- **13:06:27** Month run 1 (`20261219T130627Z`, `--month 2025-11`): 441,589 raw order lines read (220,838 loaded; 220,751 rejected as the older of November's two exports), 4,670,547 events loaded, reconcile clean, 7 promotions rebuilt (all reliable), maintenance skipped. 3 min 6.5 s.
- **13:09:35** Month run 2 (`20261219T130935Z`): the same counts. 2 min 52.8 s.

The month's counts differ from one November export (220,811 lines) because a month run takes the lines *dated* in November from every export, and the exports of those months run about an hour past midnight (finding 15): 60 lines in each November export are dated 1 December and belong to December's run, and 87 lines in the October export are dated 1 November. So 441,589 raw = 220,751 + 220,751 + 87; 220,751 rejected as the older November copy; 220,838 loaded = 220,751 + 87.
- **About 13:55** `compare_promo.py 6756938054610158400` (then in `work/`, now `work/jobs/compare_promo.py`): rows now 74, rows in the snapshot 74; rows that differ 0; rows gone or changed 0.

## Background: a bug found before this drill

On 18 December the first one-month run on the dev copy failed in `build_promo_performance`: Spark 4.1 could not plan the MERGE that writes the rebuilt promotions (`INTERNAL_ERROR`, no plan for `TableReference`), because the rebuilt rows still traced back to the `promotions` table. The rows are now copied into plain values before the MERGE. The dev check caught it before the change was committed; the history tables were never touched.

## What worked

- **Same input, same output.** Two month runs left `promo_performance` exactly as the full run built it, so a month can be rerun as often as needed.
- **Only the affected promotions were rebuilt** (7 of 74), in one MERGE commit; the other 67 rows were not rewritten.
- **The other months stayed as they were:** `load_order_lines` and `load_events` replaced only November's partitions, and reconcile still balanced every raw row of the whole history.
- **The run lock,** checked the same day during a full run: `remove_orphan_files.py --delete` refused, naming the running run and its process, and pointed to runbook section 6.

## What did not work

- **The 3-minute target is not met with room to spare.** Run 1 missed by 6.5 s. About a third of the month run is fixed cost: Spark starting (about 15 s), the reference tables (6 to 8 s), and `apply_corrections`, which reapplies all 1,884 corrections (23 to 28 s) though a November reload only needs the ones for November's order lines.

## Changes

- **Next improvement, recorded in `docs/runtime_report.md` (Next steps):** in a one-month run, apply only the corrections for that month's order lines. Estimated saving about 20 s a month run. Not done before submission: it also changes how `applied_corrections` and reconcile count corrections in a month run, which needs its own tests. Owner: Irene Djagbley Abbey. Date: first week of January 2027.
