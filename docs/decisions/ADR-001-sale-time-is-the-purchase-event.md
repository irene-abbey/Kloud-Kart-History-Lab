# ADR-001: A sale belongs to the time of its purchase event, not its order time

**Status:** accepted

**Date:** 14 December 2026

**Decision owner:** Irene Djagbley Abbey, data engineer

## Context

A promotion is a window of time: a flash sale lasts two hours, Black Friday 24. To say what a promotion did, every sale has to be placed inside or outside a window. Each sale has two times:

- `event_ts` on the purchase event in the clickstream: when the shopper pressed buy.
- `order_ts` on the order line: when the order system recorded the order.

The order time usually comes within a minute of the purchase (median 0.7 minutes), but for app orders from March 2025 to April 2026 it is 60.1 to 61.0 minutes after it, because the app's order clock ran an hour ahead (data_findings.md, finding 5). Adwoa's script uses `order_ts`.

On the dev copy, every order line has a matching purchase event and every purchase event has an order line (`reconcile`, purchases_without_order = 0 and orders_without_purchase = 0).

## Decision

`build_promo_performance` places each order in the hour of its earliest purchase event. An order with no purchase event falls back to its order time, so no order is dropped if the clickstream is ever incomplete.

## Alternatives considered

- **Order time (`order_ts`), as Adwoa does.** Simpler: no join to the clickstream. Rejected because, for a two-hour sale, a purchase in the last hour has a good chance of being recorded after the window closes. That moves real promotion sales out of the promotion and into the following ordinary hours, understating the promotion and inflating the hours after it.
- **Order time minus the average delay.** Rejected: the delay ranges from seconds to an hour, so subtracting an average moves some orders the wrong way. It replaces a known error with an invented one.

## Consequences

- Promotion results include purchases made inside the window, whenever the order system caught up.
- Costs: one more join between 5 million order lines and the purchase events, which adds time to the report stage; and the report now depends on the clickstream being complete. If purchase events were lost for a period, those orders would fall back to order time and be placed up to an hour late without any warning.
- **If this is wrong** (for example, Finance defines a sale by when the order was recorded), promotion revenue would not match Finance's figures for the same window. The change is one line in `hourly_orders()`, and the table is rebuilt in about 2 minutes (97 to 150 s measured), so the cost of reversing it is small.

## What this survives

- **Three times the volume:** unchanged. The join to purchase events grows with the data, but it is part of the report stage, which took about 1 min 30 s at today's volume.
- **The next obvious requirement, an order with several purchase events** (a basket bought in two steps): the order takes its earliest purchase time, so it is counted once, in the hour the shopper first paid.
- **Purchase events lost for a period:** those orders fall back to their order time without any warning. `reconcile` reports purchases without an order and orders without a purchase, so a gap shows up as a number in the run log, not silently.
