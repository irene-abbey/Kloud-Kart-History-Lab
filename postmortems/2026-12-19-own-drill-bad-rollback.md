# Post-mortem: own drill 2, a rollback that went too far

**Date of drill:** 19 December 2026
**Kind:** planned drill, on the dev copy (`lake.kloudkart_dev`)
**Author:** Irene Djagbley Abbey
**Blameless:** this describes what the system and the runbook allowed, not who made a mistake.

## Summary

`order_lines` was rolled back to a snapshot from before Finance's corrections, the kind of mistake runbook section 10 warns about: rolling back undoes every later change, including correct ones. `reconcile` caught it at once and refused to let the report be built. Rebuilding from `apply_corrections` put the corrections back, and the next reconcile was clean. The drill also showed that the runner's restart hint after a failed reconcile pointed to the wrong stage; that is fixed.

## Timeline (UTC)

- **13:57** `table_history.py order_lines` listed the dev snapshots. Snapshot `4357746143451678542` (18 December, 15:04:28) is the full run's `load_order_lines` write, before that run's corrections MERGE.
- **About 13:58** `rollback.py order_lines 4357746143451678542`: the table's current version went from `7561282304834157943` to that snapshot. The corrections were gone from `order_lines`; `applied_corrections` still listed 28.
- **13:59:22** Run `20261219T135922Z`, `--from-stage reconcile`. After 18 s: `Reconciliation failed: applied_corrections_not_in_order_lines is 28, expected 0; promo_lines_zero_discount is 28, expected 0.` The report and maintenance were not run.
- **14:01:21** Run `20261219T140121Z`, `--from-stage apply_corrections`: 28 applied, 7 rejected; `load_events`, `reconcile` (every check 0), `build_promo_performance` and `maintain_tables` succeeded.
- **About 14:04** Done: dev tables correct again, about 6 minutes after the bad rollback.

## What worked

- **Two independent checks caught it.** `applied_corrections_not_in_order_lines` compares the list of applied corrections with `order_lines`; `promo_lines_zero_discount` finds promotion lines with no discount. Either one alone would have stopped the run.
- **The report was protected.** A failed reconcile stops the run, so `promo_performance` was never rebuilt from the wrong `order_lines`.
- **The fix was one command,** because every stage replaces what it wrote: rerunning `apply_corrections` sets each discount again, it never adds to one.
- **Nothing was lost.** The rollback only moved the table's current version; the corrected snapshot stayed in the history until the rebuild made a new one.

## What did not work

- **The restart hint pointed to the wrong stage.** After the failed reconcile, the runner printed `rerun with --from-stage reconcile`. That would have failed again: reconcile was right, the table was wrong. Runbook section 8 said to restart from "the earliest load stage named", but the failed checks name counts, not stages, so finding the right stage took reading the code.

## Changes

- **`run_pipeline.py`:** after a failed reconcile, the hint now says to rerun from the stage that wrote the data each failed check names, and points to runbook section 8. Owner: Irene Djagbley Abbey. Date: 19 December 2026.
- **`rollback.py`:** now accepts only the curated tables' names, prints the snapshot the table is on and the one it would return to, and changes nothing unless the table name is repeated after `--confirm`. Owner: Irene Djagbley Abbey. Date: 19 December 2026.
- **Runbook section 8:** every reconcile check is listed with the stage to restart from (for this drill's two checks: `apply_corrections`). Owner: Irene Djagbley Abbey. Date: 19 December 2026.
