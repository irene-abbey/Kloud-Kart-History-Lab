# ADR-003: Table layout: order lines by month, events by day, zstd files of a few MB, and one month rebuilt alone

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
- **Compression: zstd,** Iceberg's default for Parquet, kept after comparing it with the others.
- **File size:** a few MB per file. Maintenance combines files under 4 MB only when a partition has several of them, so the day files are left alone and the many small run-log and rejected-row files are combined (`maintain_tables.py`).
- **Who reads it:** Adwoa by recent days and category, and Module 5B, which will add and read the latest days; both read by day.

## Measured

All in `docs/evidence/layout_experiments.md`, from `work/experiments/layout_experiment.py`, median of three runs. Bytes scanned are the compressed size of the columns the query reads in the files it opens, from the files' own footers (the Spark UI does not report bytes for Iceberg tables).

- **Day against month partitions, one day of Adwoa's question** (events by day, category and type), on the history table while it held both layouts: a day in month files opened one 69 MB file, scanned 25.3 MB and read 4,474,988 rows in 0.97 s; a day in day files scanned 0.8 MB and read 158,951 rows in 0.47 s.
- **The last 90 days:** on month files, 3 files, 88.2 MB scanned, 16,352,781 rows, 3.33 s; on day files, 90 files, 79.0 MB scanned, 16,035,961 rows, 3.23 s. For 90 days the gain is small (about 10% fewer bytes, the same time), because three whole months are close to 90 days; the gain is for questions about single days, 32 times fewer bytes.
- **Compression, one month of events (4,670,547 rows) as 4 files:** zstd 75.6 MB on disk, written in 3.8 s, read in 0.58 s; gzip 77.3 MB, 5.8 s, 0.64 s; snappy 104.5 MB, 4.1 s, 0.72 s; uncompressed 191.6 MB, 7.1 s, 0.86 s.
- **File count, the same month in zstd:** 4 files of 23.3 MB read in 0.97 s and 64 files of 1.6 MB in 0.92 s, but 1,024 files of 0.1 MB took 1.96 s: below about a megabyte, opening files costs more than reading them (finding 13).

## Alternatives considered

- **Keep events by month.** Rejected after the change: a question about one day reads the whole month, 32 times the bytes of its day (measured above).
- **Order lines by day as well.** Rejected: about 7,000 lines a day would make 730 very small files, and every check that reads the whole table would pay for opening them. A month of order lines (about 210,000 rows) is read in well under a second.
- **Events by day and category.** Rejected: category is not on the event, and four pieces per day would make files four times smaller for a filter the product join already gives.
- **Snappy or gzip.** Rejected: snappy files are 38% larger than zstd and read no faster; gzip is as small but slower to write (measured above).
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
