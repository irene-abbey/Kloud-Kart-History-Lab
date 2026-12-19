# ADR-002: Revenue counts delivered lines only; pending revenue is shown separately

**Status:** accepted

**Date:** 14 December 2026

**Decision owner:** Irene Djagbley Abbey, data engineer

## Context

Each order line has a status: delivered, pending, cancelled or returned. Each month was exported once, on the 2nd of the following month, so a line still pending then is pending in every copy of the data we have: the exports are snapshots taken on that day, and none was taken later (except November 2025's). 554,092 curated order lines (11%) are pending (data_findings.md, finding 6).

November 2025 is the only month exported twice. Between its two exports, 31,012 lines changed from pending to a final status: 28,123 delivered (91%), 1,751 cancelled, 1,138 returned. That is the only evidence of what pending lines become.

Adwoa's script counts every line that is not cancelled as revenue, so it includes pending and returned lines.

## Decision

In `promo_performance`:

- `revenue_ghs` is the value of delivered lines only (quantity × unit price − discount).
- `pending_revenue_ghs` is the value of pending lines, in its own column, next to it.
- Cancelled and returned lines count as neither.
- `orders` counts orders with at least one delivered or pending line. So `lift_orders` measures demand (orders placed and not cancelled or returned), while `lift_revenue` measures delivered value only: the two lifts describe different groups of orders on purpose, and the memo says which one each figure uses.

The memo to Nana states plainly that pending revenue could not be verified, and that in the one month we can check, about 9 in 10 pending lines were later delivered.

## Alternatives considered

- **Count pending as revenue (Adwoa's approach).** Rejected: it counts lines that may still be cancelled or returned as sales, and it counts returned lines as revenue outright. Late-month promotions, whose orders were most likely to be pending at export, would look better than they were.
- **Leave pending out entirely.** Rejected: about 91% of them end up delivered, so dropping them understates late-month promotions, and hides money Nana may care about.
- **Count 91% of pending revenue, using the November rate.** Rejected: one month's rate applied to two years is an estimate presented as a measurement. It is offered in the memo as context, not built into the table.

## Consequences

- Delivered revenue is a lower bound that can be trusted; delivered plus pending is an upper bound. Nana sees both and can judge.
- Costs: the table has one more column to explain, and "revenue" here will not match a figure that includes pending orders.
- **If this is wrong** (pending lines are in fact nearly all delivered), `revenue_ghs` understates promotions whose orders were pending at export. Nothing is lost: the pending value is in the next column, so the correct figure is one addition away, with no rebuild.

## What this survives

- **Three times the volume:** unchanged; it is one extra column.
- **The next obvious requirement, a new order status** (for example `refunded`): it would count as neither delivered nor pending, so it would quietly fall out of both columns. `load_order_lines` rejects any status it does not know, with the reason, so a new status stops in `rejected_rows` until someone decides which column it belongs in.
- **Months exported again later,** as November 2025 was: the latest export is kept, so pending lines that were settled move into `revenue_ghs` on the next run, with no change to the code.
