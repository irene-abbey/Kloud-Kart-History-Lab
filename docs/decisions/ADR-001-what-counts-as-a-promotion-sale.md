# ADR-001: What counts as a promotion's sale: placed by the purchase, delivered revenue only, the reseller apart

**Status:** accepted

**Date:** 14 December 2026; the reseller rule added on 18 December 2026

**Decision owner:** Irene Djagbley Abbey, data engineer

This note records three judgement calls that together decide which sales a promotion is credited with. They were separate notes until 19 December and were merged so that one note answers one question.

## Context

- **When a sale happened.** Each sale has two times: `event_ts` on the purchase event (when the shopper pressed buy) and `order_ts` on the order line (when the order system recorded it). The order time usually follows within a minute (median 0.7 minutes), but for app orders from March 2025 to April 2026 it is 60.1 to 61.0 minutes later, because the app's order clock ran an hour ahead (data_findings.md, finding 5). Adwoa's script uses `order_ts`. A flash sale lasts two hours.
- **Which sales count as revenue.** Each order line is delivered, pending, cancelled or returned. Each month was exported once, two days after it ended, so a line pending then is pending in every copy we have; 554,092 curated lines (11%) are pending (finding 6). Only November 2025 was exported twice: between its two exports, 31,012 lines left pending, 28,123 of them (91%) delivered, 1,751 cancelled and 1,138 returned. Adwoa's script counts every line that is not cancelled, so it counts pending and returned lines as revenue.
- **Whose sales.** One account buys like a reseller: 35,637 order lines, 29,668 of them with 50 or more units, worth GHS 2,251,787,242, 35.4% of the value of all order lines; the next largest customer is 0.1% (finding 16). It buys inside promotion hours at the same rate as everyone else (7.4% of its delivered value, and of everyone else's), yet inside those hours it is 35.4% of delivered revenue, and most of it in some sales (60.5% of FS2506C). Its orders look real.

## Decision

1. **A sale belongs to the hour of its earliest purchase event.** `build_promo_performance` places each order there; an order with no purchase event falls back to its order time, so no order is dropped if the clickstream is ever incomplete.
2. **Revenue is delivered lines only; pending is shown beside it.** In `promo_performance`, `revenue_ghs` is the value of delivered lines (quantity × unit price − discount) and `pending_revenue_ghs` the value of pending lines. Cancelled and returned lines count as neither. `orders` counts orders with a delivered or pending line, so `lift_orders` measures demand and `lift_revenue` delivered value, and the memo says which figure uses which. The memo gives the November rate (about 9 in 10 pending lines later delivered) as context, not as a correction.
3. **The reseller is kept in the tables but left out of the promotion measures.** Its order lines stay in `order_lines`. `orders`, `revenue_ghs`, `pending_revenue_ghs` and `discount_ghs`, their baselines and the lifts leave it out, and `reseller_orders` and `reseller_revenue_ghs` show what it bought in each promotion's hours. Its id is written once, in `RESELLER_CUSTOMER_IDS` (`schemas.py`); documents call it the reseller account.

## Alternatives considered

- **Order time, as Adwoa does.** Rejected: in a two-hour sale, a purchase in the last hour is often recorded after the window closes, which moves real promotion sales into the ordinary hours after it. **Order time minus the average delay:** rejected, because the delay ranges from seconds to an hour, so an average moves some orders the wrong way.
- **Count pending as revenue.** Rejected: it counts lines that may still be cancelled or returned, and returned lines outright; late-month promotions would look better than they were. **Leave pending out entirely:** rejected, since about 9 in 10 end up delivered. **Count 91% of pending:** rejected, because one month's rate applied to two years is an estimate shown as a measurement.
- **Count the reseller like everyone else.** Rejected: one buyer's ordering times would decide many lifts, invisibly. **A quantity threshold (for example 20 units):** rejected for now, since no other customer buys like this and a threshold would also remove an ordinary shopper's occasional large order; it becomes the better rule if a second reseller appears. **Deleting its lines:** rejected; they are real sales that Finance's totals need.

## Consequences

- Promotion results describe purchases made inside the window by ordinary shoppers, counted as delivered value, with pending and the reseller each one column away.
- Costs: the report joins 5 million order lines to the purchase events, which adds to the report stage (90 to 150 s measured for the whole stage), and it depends on the clickstream being complete; totals in `promo_performance` no longer add up to all sales; "revenue" will not match a figure that includes pending orders.
- **If this is wrong:** if Finance defines a sale by when the order was recorded, promotion revenue will not match Finance's for the same window; the change is one line in `hourly_orders()` and a report rebuild of about 2 minutes. If pending lines are nearly all delivered, `revenue_ghs` understates late-month promotions, and the correct figure is one addition away. If the reseller does respond to promotions, the lifts understate those promotions, and its columns show by how much.

## What this survives

- **Three times the volume:** unchanged; the purchase join grows with the data inside the report stage, and the other two rules are a condition and two sums.
- **An order with several purchase events:** it takes the earliest, so it is counted once.
- **A new order status, such as `refunded`:** `load_order_lines` stops before writing when any line has a status it does not know (`tables.stop_on_unknown_values`, limit 0 rows), so nothing changes until someone decides which column the status belongs in and adds it to `schemas.py`.
- **Months exported again later, as November was:** the latest export is kept, so settled lines move into `revenue_ghs` on the next run.
- **A second reseller:** add its id to `RESELLER_CUSTOMER_IDS`, or switch to a quantity rule, and rebuild `promo_performance`.
- **Purchase events lost for a period:** those orders fall back to their order time; `reconcile` reports purchases without an order and orders without a purchase, so the gap shows as a number in the run log.
