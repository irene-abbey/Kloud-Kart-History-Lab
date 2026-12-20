# ADR-002: Each promotion is compared with the same hours in the 4 weeks before, and weak comparisons are marked unreliable in the table

**Status:** accepted

**Date:** 14 December 2026

**Decision owner:** Irene Djagbley Abbey, data engineer

## Context

Nana's question is whether promotions bring in more than they cost. A promotion's own totals cannot answer that: a two-hour sale on a Friday evening has to be compared with what that category normally does on a Friday evening. Sales vary by hour of day and day of week, so the comparison has to match both.

Three things can make a comparison wrong:

- The comparison period contains another promotion, so the lift partly includes a promotion (the learning path warns about exactly this).
- The comparison period is not ordinary: 12 and 13 July 2025 have almost no activity because of the platform switch (data_findings.md, finding 9).
- The numbers are too small: with a few orders, one order more or less moves the lift by tens of per cent.

## Decision

- **Baseline:** the same hours, on the same weekday, in each of the 4 weeks before the promotion, for the same category (the whole store for Black Friday). The baseline is the average of the usable weeks.
- **A baseline week is left out** if any of its hours is before the history starts (1 October 2024), on 12 or 13 July 2025, or inside another promotion covering the same products.
- **Lift** = promotion ÷ average baseline week − 1, for each step of the funnel: views, cart adds, purchases, orders and revenue.
- **Reliable** is false, with the reason written in `reliability_note`, when fewer than 2 baseline weeks are usable, or the promotion or an average baseline week has fewer than 30 orders, or (since 20 December) more than half of the promotion's counted revenue was still pending when its month was exported. Revenue is delivered lines only (ADR-001), so a promotion whose lines were mostly still pending looks smaller than it was; each month was exported once, two days after it ended (finding 6).

## Alternatives considered

- **The whole day before the promotion.** Rejected: a different weekday, and a full day against a two-hour window measures time of day rather than the promotion.
- **The average of all non-promotion hours.** Rejected: an evening sale compared with an average that includes 4 a.m. looks enormously successful.
- **The same hours one week before only.** Rejected: one week is easily disturbed (a public holiday, a payday). Four weeks smooth that; more than four starts reaching into a different season.
- **Report every lift and leave it to the reader.** Rejected: the past review flagged low-count results that were not marked unreliable in the table itself. A reader of the table should not need the ADR to know which numbers to trust.

## Consequences

- Every lift compares like with like, and no lift contains another promotion.
- Costs: promotions early in the history have fewer usable weeks (the first, FS2410A, has none) and are marked unreliable however large they are. Black Fridays lose weeks to flash sales on the same Fridays (BLACKFRI25 kept 2 of 4 on dev). The 30-order threshold is a judgement, not a statistical test. The pending rule marks 11 flash sales unreliable (FS2501C, FS2503C, FS2506C, FS2509C, FS2510C, FS2512C, FS2601C, FS2602C, FS2603B, FS2603C and FS2608C), plus BLACKFRI24: 60 of 74 promotions are reliable instead of 72 (run `20261220T221932Z`). They come back once the order system re-exports those months (memo, recommendation 4).
- **If this is wrong:** if the 4 weeks before were unusual (for example, the run-up to Christmas), lifts in late December are overstated or understated, and nothing in the table shows it. The thresholds and the number of weeks are constants at the top of `build_promo_performance.py`; changing them and rebuilding the table takes about 2 minutes (90 to 150 s measured).

## What this survives

- **Three times the volume:** unchanged; the baseline is built from hourly totals, so it grows with the number of hours, not the number of events.
- **More promotions running at the same time:** more baseline weeks are left out, so more promotions are marked unreliable with the reason given. The table says so rather than reporting a contaminated lift.
- **The next obvious requirement, a promotion that does not start on the hour:** the job stops with a message instead of reporting wrong hourly totals.
- **A different threshold or number of weeks:** `MIN_ORDERS`, `MIN_BASELINE_WEEKS` and `BASELINE_WEEKS` are constants at the top of `build_promo_performance.py`; changing one and rebuilding the table takes about 2 minutes.
