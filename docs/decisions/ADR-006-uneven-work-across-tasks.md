# ADR-006: Uneven work across tasks is designed out where it would come from, and measured where it remains

**Status:** accepted

**Date:** 20 December 2026

**Decision owner:** Irene Djagbley Abbey, data engineer

## Context

Spark splits each stage into tasks across 4 CPUs; a stage takes as long as its slowest task. If one task gets far more work than the others, three CPUs wait for one. In this data, uneven work could come from five places:

- **Busy keys:** one reseller account is 35.4% of all order value (finding 16); flash sales put a large share of a day's traffic into two hours; Black Friday is one very large day.
- **Repeated events:** 429,495 event ids arrive twice (finding 3), and keeping one copy of each means ranking copies of the same id.
- **Uneven files:** the clickstream arrives as 9,229 files of very different sizes (finding 13), and after the mid-lab change the events table held 24 month files of about 69 MB beside 30 day files of about 2.3 MB.
- **Uneven months:** order volume grew from about 2,600 a day to about 4,000, so later months are larger than earlier ones.
- **Joins with small tables:** products (1,200 rows) and promotions (74) are joined to millions of rows.

## Decision

- **No step groups or joins by customer,** so the reseller's 35% never lands on one task; it is a measurement question, handled in ADR-001, not a work question.
- **Repeats are ranked only where they exist.** The ids that appear more than once are found first, from the `event_id` column alone, and only those events go through the ranking window; the other 107 million are not shuffled for it (`load_events.keep_first_delivery`; ADR-004).
- **Small tables are broadcast,** copied to every task instead of shuffling millions of rows to meet them: the repeated ids explicitly (`F.broadcast`), and the product list and promotion hours by Spark itself, which broadcasts any table under 10 MB.
- **Events are written by day,** so the unit of work for writing is a day, not a month: about 147,000 events, against 4.5 million for a month. A large month or Black Friday adds one larger day, not one much larger task.
- **Adaptive execution stays on, with partitions merged to 16 MB after a shuffle** (`settings.SHUFFLE_PARTITION_TARGET`). It splits a skewed join partition when it finds one and merges small ones; the 16 MB target came from measurement (docs/runtime_report.md, tuning step 3).

## Evidence

- **Before tuning (14 December), from the event log:** every stage's time was close to its total task time divided by 4, so the 4 CPUs were busy throughout; the problem was the amount of work, not one slow task (docs/runtime_report.md, Where the time went).
- **Repeat detection over every event, from the Spark UI** (`docs/evidence/tuning_experiments.md`): with month and day files mixed, the most uneven stage was the read of the events table, whose slowest task took 3.0 to 4.0 times the median (18 to 23 s), because one month file holds as much as 30 day files. After the shuffle, with 1,000 partitions, no task took more than 0.2 s.
- **After the final full runs, with every month in day files:** the same repeat detection read the table in 253 tasks; the slowest task took 3.1 to 5.2 times the median, but at most 5.2 s, and nothing spilled to memory or disk (`docs/evidence/tuning_experiments.md`, last two lines). Uneven in ratio, too small in seconds to hold a stage back.
- **Day partitions:** 730 day files; the median day holds 140,290 events and the largest 381,656 (2.7 times the median, a Black Friday-sized day), at most 5.3 MB (`docs/evidence/day_partitions.txt`). One day has only 87 events, at the edge of the history; small files cost opening time, not uneven work.

## Alternatives considered

- **Salting busy keys** (adding a random number to a key so its rows spread over several tasks). Rejected: no step groups by a busy key; it would add work and code for a problem the tasks do not have.
- **Repartitioning every input to equal sizes before work.** Rejected: a full shuffle of 108 million rows costs minutes (7.2 GB moved in the pre-tuning write); the data reaches the CPUs evenly enough without it.
- **Adaptive execution off, with a fixed number of partitions.** Measured: 200 partitions took 90 to 97 s against 74 to 82 s for the chosen setting, and 16 partitions spilled 1.6 GB to disk and took 126 to 129 s. A fixed number also has to be retuned as the data grows.

## Consequences

- Work spreads over the 4 CPUs without code written for skew, and a bigger machine with more CPUs can use them (ADR-005).
- Costs: about 730 event files instead of 24, and the 16 MB setting is one more value to understand.
- **If this is wrong** (a new step groups by customer or by promotion hour, or a source sends one giant file), one task will dominate a stage. The sign is in the Spark UI and the history server: one task's time far above the median in the stage's task summary. The fixes, in order: broadcast the small side, filter before the shuffle, and salt the key only if neither helps.

## What this survives

- **Three times the volume:** days grow to about 440,000 events, still small units, and the repeat ranking grows with the repeats, not the whole table.
- **A one-month run:** it reads only that month's folders and writes 28 to 31 day partitions, so its tasks are even by construction.
- **A promotion much larger than the others:** the promotion report aggregates by hour and category before joining to promotions, so a big sale is a larger sum, not a larger task.
