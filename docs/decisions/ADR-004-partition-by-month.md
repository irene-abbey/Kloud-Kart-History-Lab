# ADR-004: Curated order lines and events are split by month of their own time, and one month can be rebuilt alone

**Status:** accepted

**Date:** 14 December 2026

**Decision owner:** Irene Djagbley Abbey, data engineer

## Context

- 5.3 million order lines and 108 million events over 24 months.
- The brief requires one month to be reprocessed in under 3 minutes, without rebuilding the rest.
- The raw folders do not line up with calendar months: monthly order exports also hold orders from up to an hour after midnight on the 1st (data_findings.md, finding 15); old-platform event folders hold events from up to 3 days before their month; new-platform folders receive re-sent events up to 6 days late (finding 3).
- Promotion queries read a two-hour or 24-hour window, never a whole year.

## Decision

- `order_lines` is partitioned by `months(order_ts)`, `events` by `months(event_ts)`: one folder per month of the row's own time, never of the folder it arrived in.
- Loads write with `overwritePartitions()`: a run replaces only the months it produced, in one commit, so a one-month rerun leaves every other month untouched.
- A one-month run of `load_events` reads only the folders that can hold that month's events: from the 1st of the month to `MAX_FOLDER_LAG_DAYS` (7) after its end. The full load checks every event against that limit and stops if one arrived later, so the shortcut can never silently miss events.
- `rejected_rows` is partitioned by source and month, so replacing one source's rejected rows for one month is also one commit.

## Alternatives considered

- **Partition by day.** Rejected: about 730 partitions per table, and on this machine many small files, which finding 13 shows is what makes reading slow. A month of events is about 4.5 million rows: large enough for good files, small enough to rewrite in minutes.
- **Partition by the raw export folder (`export_date`, `ingest_date`).** Rejected: a month's rows would sit in several folders, so rebuilding one month would mean rewriting neighbours too, and re-sent events would land in the wrong month.
- **No partitioning; rebuild everything every time.** Rejected: fails the 3-minute requirement, and a full rewrite for one bad month is a long window in which a failure affects every month.

## Consequences

- One month is rebuilt alone. Each table's write is one commit, so a reader of that table sees its old month or its new one, never a mix. A stage writes two tables (the curated table and `rejected_rows`) in two commits; a stop between them makes `reconcile` fail until the stage is rerun.
- Costs: a two-hour promotion query still reads a whole month of events (about 4.5 million rows) rather than one day. `MAX_FOLDER_LAG_DAYS` is a setting someone has to understand; if the source starts delivering events later than 7 days, the full load stops until it is raised.
- **If this is wrong** (most queries turn out to be by day or by category), queries read more than they need. Iceberg can change the partitioning of new data without rewriting old data (partition evolution), so the fix does not need a full rebuild.

## What this survives

- **Three times the volume:** a month of events becomes about 13 million rows, still a reasonable size for one month's files, so the partitioning holds. Rebuilding one month would take about 3 times as long (around 5 minutes for the loads alone).
- **The next obvious requirement, events delivered later than 7 days:** the full load stops and names how many events were late, so `MAX_FOLDER_LAG_DAYS` can be raised before any month rerun misses them.
- **Queries by day or by category becoming the norm:** Iceberg can change the partitioning of new data without rewriting the old, so no full rebuild is needed.
