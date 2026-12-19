# ADR-007: The reseller account is kept in the tables but left out of the promotion measures

**Status:** accepted

**Date:** 18 December 2026

**Decision owner:** Irene Djagbley Abbey, data engineer

## Context

One customer account (its id is in `RESELLER_CUSTOMER_IDS` and in data_findings.md, finding 16) buys like a reseller: 35,637 order lines, 29,668 of them with 50 or more units (up to 200), worth GHS 2,251,787,242. That is 35.4% of the value of all order lines; the next largest customer is 0.1% (data_findings.md, finding 16; `work/notebooks/explore.ipynb`).

A promotion's lift compares its hours with the same hours in the weeks before. A few of this account's orders landing inside a two-hour sale, or inside one baseline week, can move a promotion's revenue lift far more than all ordinary shoppers together. The lift would then describe one buyer's timing, not the promotion.

The account does not buy more during promotions: 7.4% of its delivered value falls inside promotion hours, exactly the same share as for everyone else. Its orders inside a sale are there by timing, not because of the sale. Yet inside promotion hours it is 35.4% of all delivered revenue (GHS 134.0 million), and in some sales most of it (60.5% of FS2506C).

The orders look real: valid products and prices, mostly delivered. Nothing says they are errors.

## Decision

- The account's order lines stay in `order_lines`, with every other line. Nothing is deleted or rejected.
- In `promo_performance`, `orders`, `revenue_ghs`, `pending_revenue_ghs` and `discount_ghs`, their baselines and the lifts built on them leave the account out.
- Two columns report what was left out, in the promotion's own hours: `reseller_orders` and `reseller_revenue_ghs` (delivered value). Each promotion shows how much of its window this account was.
- The account is named once, in `RESELLER_CUSTOMER_IDS` in `build_promo_performance.py`. Views, cart adds and purchase events are not changed.

## Alternatives considered

- **Count the account like everyone else (the earlier version).** Rejected: one buyer's ordering times would decide many lifts, and nobody could see it from the table.
- **Leave out any line above a quantity threshold (for example 20 units).** Rejected for now: no other customer buys like this, so a threshold only adds a number to defend, and it would also remove the occasional large order from an ordinary shopper. If a second reseller appears, a threshold becomes the better rule.
- **Delete or reject the account's lines.** Rejected: they are real sales, and Finance totals must still include them.

## Consequences

- The promotion figures describe ordinary shoppers, which is what a promotion is meant to move. Revenue and lifts are lower than in the earlier version, and the memo's numbers change with them.
- Totals in `promo_performance` no longer add up to all sales: the reseller's part is in its own columns, so the full figure is one addition away.
- **If this is wrong** (the account does respond to promotions), the lifts understate those promotions. Nothing is lost: `reseller_orders` and `reseller_revenue_ghs` show how much the account bought in each window, and the business can decide.

## What this survives

- **Three times the volume:** unchanged; it is one condition and two sums.
- **The next obvious requirement, a second reseller:** add its customer id to `RESELLER_CUSTOMER_IDS`, or switch to a quantity rule, and rebuild `promo_performance` (about two minutes; no other table changes).
- **A one-month run:** the same rule applies to the promotions it rebuilds, so a month run still matches the full build.
