# ADR-004: Order lines are split by month and events by day, and one month can be rebuilt alone

**Status:** accepted; revised on 20 December 2026 for the mid-lab requirement change (events from month to day)

**Date:** 14 December 2026

**Decision owner:** Irene Djagbley Abbey, data engineer

## Context

- 5.3 million order lines and 108 million events over 24 months.
- The brief requires one month to be reprocessed in under 3 minutes, without rebuilding the rest.
- The raw folders do not line up with calendar months: monthly order exports also hold orders from up to an hour after midnight on the 1st (data_findings.md, finding 15); old-platform event folders hold events from up to 3 days before their month; new-platform folders receive re-sent events up to 6 days late (finding 3).
- Promotion queries read a two-hour or 24-hour window, never a whole year.
- Mid-lab change: Adwoa's questions now mostly look at the last 90 days, by day and by category. The change had to land on the existing tables, without rebuilding two years of history.

## Decision

- `order_lines` is partitioned by `months(order_ts)`, `events` by `days(event_ts)`: by the row's own time, never by the folder it arrived in.
- `events` was first partitioned by month. For Adwoa's change it was moved to day partitions by partition evolution (`ALTER TABLE ... REPLACE PARTITION FIELD`, in `tables.evolve_tables`). That changes only the table's metadata: no data file is rewritten, every earlier snapshot stays readable, and rows written before keep their month layout until a run rewrites their month. `table_history.py events` shows the data files by the partitioning they were written with.
- Category is not a partition: it belongs to the product, not the event, and the 1,200-row product table is joined in at almost no cost. Partitioning by category as well would split every day into four small pieces.
- Loads replace a time range, not a list of partitions: one month, or the whole history period (`tables.time_range`). The same rows are replaced whichever partitioning each file was written with, so a one-month rerun leaves every other month untouched before and after the change.
- A one-month run of `load_events` reads only the folders that can hold that month's events: from the 1st of the month to `MAX_FOLDER_LAG_DAYS` (7) after its end. The full load checks every event against that limit and stops if one arrived later, so the shortcut can never silently miss events.
- `rejected_rows` is partitioned by source and month, so replacing one source's rejected rows for one month is also one commit.

## Alternatives considered

- **Keep events by month.** Rejected after the change: a question about one day reads the whole month (about 4.5 million events), and the last 90 days read four months.
- **Order lines by day as well.** Rejected: about 7,000 lines a day would make 730 very small files, and every check that reads the whole table would pay for opening them. A month of order lines (about 210,000 rows) is read in well under a second.
- **Events by day and category.** Rejected: category is not on the event, and four pieces per day would make files four times smaller for a filter the product join already gives.
- **Partition by the raw export folder (`export_date`, `ingest_date`).** Rejected: a month's rows would sit in several folders, so rebuilding one month would mean rewriting neighbours too, and re-sent events would land in the wrong month.
- **Rebuild the tables in the new layout.** Rejected by the brief, and unnecessary: partition evolution applies to new writes, and the old files stay correct.

## Consequences

- One month is rebuilt alone. Each table's write is one commit, so a reader of that table sees its old month or its new one, never a mix. A stage writes two tables (the curated table and `rejected_rows`) in two commits; a stop between them makes `reconcile` fail until the stage is rerun.
- After the change, a day or 90-day question on events reads only those days' files once their months have been rewritten. Until then, older months are still read whole; the next full run rewrites them by day.
- Costs: about 730 event files instead of 24, and more table metadata to read. `MAX_FOLDER_LAG_DAYS` is a setting someone has to understand; if the source starts delivering events later than 7 days, the full load stops until it is raised.
- **If this is wrong** (most questions turn out to be by category, or by month again), the same partition evolution changes the layout of new data, again without rewriting the old.

## What this survives

- **Three times the volume:** a day of events becomes about 440,000 rows, a better file size than today's; a month of order lines about 630,000 rows. Rebuilding one month takes about 3 times as long.
- **The next obvious requirement, events delivered later than 7 days:** the full load stops and names how many events were late, so `MAX_FOLDER_LAG_DAYS` can be raised before any month rerun misses them.
- **A further layout change:** made the same way, on the existing table, with nothing rewritten.
