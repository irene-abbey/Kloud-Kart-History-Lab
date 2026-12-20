# Post-mortem: rehearsal of the brief's Drill 2, a changed column in a new export

**Date of rehearsal:** 20 December 2026
**Kind:** planned rehearsal on a scratch copy of the dev order exports, before the instructor's unannounced drill
**Author:** Irene Djagbley Abbey
**Blameless:** this describes what the system and the runbook allowed, not who made a mistake.

## Summary

`work/experiments/drill2_changed_column.py` copied the dev order exports into a scratch folder (the raw exports are never touched), added a new export beside them made from the last real one with one column changed, and ran the pipeline's own read of the order exports. Two changes were tried, one at a time: `discount_ghs` renamed to `discount_amount_ghs`, and `quantity` stored as text. Both times the pipeline stopped before reading a single row, with a message naming the file and the exact difference. Nothing was written. Impact on Nana's numbers: none; the failure the drill tests, wrong numbers produced silently, did not happen.

## Timeline (UTC)

- **About 00:30** First attempt failed for a reason in the rehearsal script, not the pipeline: it named the new export `export_date=2026-10-02`, the date of a real dev export. Fixed by using `export_date=2026-11-02`, a month after the last real export.
- **00:40** Second attempt: both changes caught, but each message also listed an `export_date` column, because the script had read the source file in a way that adds the folder name as a column. Fixed by reading the file alone.
- **00:41** Third attempt: each message lists only the intended change (`docs/evidence/drill2_rehearsal.md`).

## What the runbook got right

- **Section 8 has the message and the action:** `Schema contract failed for <file>`: do not change the raw file; if the new layout is expected, add it as a new version in `schemas.py` once its meaning is confirmed; until then the pipeline stays stopped.
- **The contract runs before any read,** so a changed file cannot produce a half-loaded table.

## What it got wrong

- **The message compares the file with every known version,** so it also reports differences that have nothing to do with the change (against the older version, `customer_id is string, expected int64`). The runbook did not say which comparison to read.

## Contributing factors

- Order exports have two versions (finding 7), and every new file is compared with both.

## Follow-up actions taken

- **Runbook, section 8:** read the comparison with the newest version (for orders, `text_customer_id`); the differences listed there are the change. Owner: Irene Djagbley Abbey. Date: 20 December 2026.
- **`tests/test_schemas.py`:** a renamed column, a changed type and moved CSV columns each raise `SchemaContractError` and name the difference, so the contract is checked on every push. In place before the rehearsal (added 19 December 2026); the rehearsal confirmed it. Owner: Irene Djagbley Abbey.
- **The quiet form of the change, a new meaning with the same schema,** now stops the load stage too: a status, channel or event type the pipeline does not know, or more than 1% of order lines priced over 10 times away from their list price or discounted beyond their value (`tables.stop_on_unknown_values`, `load_order_lines.stop_on_prices_out_of_range`, `tests/test_source_changes.py`; runbook, section 8). Found missing in review after the rehearsal, which only changed a column's name and type. Owner: Irene Djagbley Abbey. Date: 20 December 2026.
