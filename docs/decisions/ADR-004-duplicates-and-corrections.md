# ADR-004: Duplicates keep the latest export and the first delivery; Finance's corrections are applied with a MERGE

**Status:** accepted

**Date:** 14 December 2026

**Decision owner:** Irene Djagbley Abbey, data engineer

## Context

Three sources repeat rows, and each repeat needs a rule:

- **November 2025's orders were exported twice** (data_findings.md, finding 1): all 220,811 of its lines appear in both exports, and 31,012 of them changed status between the two.
- **The new platform re-sent batches of events** (finding 3): 429,495 event ids arrive twice, the second copy identical to the first and up to 6 days later.
- **Finance listed 2 corrections twice** (finding 12).

Finance supplied 1,891 corrections (findings 4, 11 and 12):

- 1,886 correct the discount on app orders in flash sale FS2603A, which were recorded as 0.00. They cover 1,884 order lines, because 2 lines are listed twice with identical values.
- 5 are customer complaint refunds whose order ids (11 characters) match no order line; every real order id has 10.

Without the corrections, FS2603A's revenue is overstated by the missing discounts: the exact disagreement between Marketing and Finance that Nana has to settle. The corrected and uncorrected figures both need to be available.

## Decision

**Duplicates.**

- Order lines: the latest export of each order line decides, ranked before any check, so a latest export that fails a check is rejected rather than replaced by an older, out-of-date copy. Older exports go to `rejected_rows` as superseded (`load_order_lines.split_latest`).
- Events: the first delivery of each event id is kept (earliest folder, then file name); later copies go to `rejected_rows` as repeated copies. Only ids that appear more than once go through the ranking, so the 107 million other events are not shuffled for it (`load_events.keep_first_delivery`; ADR-006).

**Corrections.** `apply_corrections` runs after the order lines are loaded, on every run:

1. Each correction is checked: keys present, discount not negative, the order line exists, the reason is the promotion discount reason, the line has a promo code, and the discount is not larger than the line's value. A failure is stored in `rejected_rows` with its reason.
2. One correction per order line: identical copies keep one; copies that disagree are all rejected, since there is no way to tell which is right.
3. The rest are applied with one `MERGE INTO order_lines ... WHEN MATCHED THEN UPDATE SET discount_ghs = ..., correction_reason = ...`. Since Finance's mid-lab request, every corrected line carries Finance's reason in `correction_reason`; every other line leaves it empty. The column was added to the existing table with `ALTER TABLE ... ADD COLUMN` (`tables.evolve_tables`), which rewrites no data.
4. The job checks that every applied correction now shows in `order_lines` with its discount and its reason, and `reconcile` checks that no line carries a reason without a correction behind it.

**Values that change meaning but keep their schema** (Drill 2's quiet case) stop the load stage before it writes, with two limits set in `settings.py`:

- **Unknown values: 0 rows.** A status, channel or event type not listed in `schemas.py` means the source has added one; the history has none, so the first one stops the run (`tables.stop_on_unknown_values`).
- **Prices out of range: 1% of order lines, at 10 times.** A line priced more than 10 times above or below its product's list price, or discounted by more than its value, looks like a change of unit or meaning (pesewas for cedis, a percentage for an amount). Every line in the history is at its list price or free, so 1% leaves room for a few odd lines while a real change, which would affect nearly every line, stops the run (`load_order_lines.stop_on_prices_out_of_range`). Checked on the full history on the final commit (README, Tested on).

The values before the correction stay readable through the table's history (`VERSION AS OF`) for 30 days. `corrections_before_after.py` shows them: for FS2603A, the discount on its 1,884 corrected lines went from 0.00 to GHS 347,582.51, and its delivered revenue net of discount from GHS 1,228,485.46 to GHS 921,359.65 (`docs/evidence/corrections_before_after.txt`).

## Alternatives considered

- **Keep the first export of each order line.** Rejected: the second export is the order system's later, better-informed view; 28,123 of the 31,012 changed lines had moved from pending to delivered.
- **Remove repeated events with a distinct over all columns.** Rejected: it shuffles all 108 million events to remove 0.4% of them, and it would keep both copies if a re-sent copy ever differed in one field.
- **Correct the raw data, then reload.** Rejected: the raw exports are read-only evidence; changing them destroys the record of what the order system actually said.
- **Apply corrections only in the report** (join them in `build_promo_performance`). Rejected: then `order_lines` disagrees with the report, and anyone querying it directly gets the uncorrected discount.
- **Keep a separate corrected column** (`discount_ghs` and `corrected_discount_ghs`). Considered seriously: the before and after would be visible in every row for ever. Rejected for now because every query would have to remember which column to use; the table history keeps the before and after instead. If Finance needs the original permanently, this is the change to make.
- **Apply refunds as discounts.** Rejected: a refund after a complaint is not a missing promotion discount; it would wrongly reduce a promotion's revenue. And they match no order.

## Consequences

- `order_lines` holds Finance's discounts; FS2603A's revenue is net of its real discounts.
- Rerunning gives the same result: the MERGE sets a value, it never adds to one. After a one-month reload of order lines, this stage puts the corrections back.
- Costs: the original discount is only readable for as long as table history is kept (30 days, `maintain_tables.py`). The 5 refunds are not applied anywhere; they are listed for Finance.
- **If the limits are wrong:** a genuine change, such as a new status added on purpose or a price rise of more than ten times, stops the load until someone adds the value to `schemas.py` or raises the limit; until then the tables keep their last good version and the report is a day old. Limits set too loose would let up to 1% of lines in another unit through, which `reconcile` would not catch.
- **If this is wrong** (Finance meant the copies to be applied twice, or a refund to reduce revenue), FS2603A's revenue is off by the amount of those few rows. Every refused correction is in `rejected_rows` with its reason, so the effect can be measured and changed without guessing.

## What this survives

- **Three times the volume:** unchanged; the MERGE touches only the corrected lines and the months they sit in (one month for FS2603A).
- **The next obvious requirement, Finance correcting a value already corrected:** each run applies the latest list in full, and the MERGE sets the value, so a changed correction simply replaces the old one. Two different values for the same line in one list are both rejected, with the reason.
- **A month of order lines reloaded:** `apply_corrections` runs after every load, so the corrections come back on the same run.
- **Finance needing the original discount kept for ever:** the before value is readable only for 30 days of table history; that is the point at which to add a separate column.
