# Improvement beyond the brief: nothing half-written, and a clean-up tool for stopped runs

## The problem it solves

The brief asks for curated tables and for a recovery when a job is stopped part way through a write. Two gaps remained after the pipeline met the brief.

1. **One table could be seen half-replaced.** Each load stage replaced its rejected rows in two steps: delete the old ones, then add the new ones. Each step was its own commit. A run stopped between the two left `rejected_rows` with a source's rows missing, and anyone reading it in that moment saw a half-written result. The reconciliation (raw = curated + rejected) would have looked broken when nothing was actually lost.
2. **A stopped write leaves files behind, and the standard tool refuses to remove them.** When Spark is stopped mid-write, the Parquet files it already wrote stay in the table's folder. No table version refers to them, so no reader sees them, but they take space and confuse anyone listing the folder. Iceberg's `remove_orphan_files` procedure refuses to touch files less than 24 hours old, to protect writes still in progress. So in the hour after a failure, when the on-call person needs it, the standard tool cannot help.

## What I built

1. **Every replacement is now one commit.** `rejected_rows` is now split by source and month, and `tables.replace_rejected()` replaces a source's rows (or one month of them) with a single `overwrite` of exactly that part of the table. Every write to a table is now a single commit: a reader of that table sees the old version or the new one, never a mix. A stage that writes more than one table still does so in one commit per table (two for the loaders; three for `apply_corrections`: the MERGE, `rejected_rows` and `applied_corrections`); a stop between them leaves the counts unbalanced, `reconcile` fails, and rerunning the stage puts both right.
2. **`work/jobs/remove_orphan_files.py`.** It compares the Parquet files on disk with every file any table version still refers to, and lists the difference with its size. It deletes them only when run with `--delete`. In place of the 24-hour wait, the protection is the pipeline's run lock: `run_pipeline.py` holds a lock file while it runs, and `--delete` refuses while that file exists, then holds the lock itself while it lists and deletes, so no run can start and write new files meanwhile (`runbooks/recovery.md`, section 6). The first version relied on a rule, check with `pgrep -f spark-submit` that nothing is running; testing it showed that search finds nothing even while a run is going, so the rule could not protect anyone and was replaced by the lock.

## What it is worth to the people who use the tables

- **To Adwoa and anyone reading the tables:** no table is ever seen half-replaced. Before the change, a run stopped at the wrong moment would have shown a source's rejected rows missing, and the reconciliation would have looked broken when nothing was lost.
- **To whoever is on call:** after a stopped run, the leftover files can be found and removed in minutes, following the runbook, instead of waiting 24 hours for the standard tool or deleting files by hand in the warehouse.
- **To the person reviewing a recovery:** the tool prints exactly which files it found and their size, so a clean-up can be checked, not taken on trust.

## Evidence

- After the change, a full dev run and a full history run passed `reconcile`, with `rejected_rows` rebuilt under its new split: 650,896 rows on the full history, exactly orders + events + corrections rejected.
- On a healthy table the tool finds nothing: `lake.kloudkart.events: 0 files (0.0 MB) that no snapshot refers to.`
- A real stopped run: run `20261214T161152Z` was stopped when the machine was shut down during `build_promo_performance`. The next morning, following the runbook, the run log showed 5 stages succeeded and nothing for stage 6; the tool found 0 leftover files in `promo_performance`, `events` and `order_lines`, so nothing half-written had been visible; the next full run rebuilt everything and `reconcile` passed.
- A real kill in the middle of a write: on 18 December a full run was killed for running out of memory during `load_events`. Following the runbook, the tool found 0 leftover files in `events` and `rejected_rows`, the table history showed the half-done write had never become part of `events`, and the next full run passed `reconcile` (`postmortems/2026-12-18-out-of-memory-kill.md`).
- A stop during a write, rehearsed for the brief's Drill 1 on the dev copy: the tool listed 23 files (30.2 MB) the stopped `load_events` write had left, deleted them, and listed 0 afterwards; the table's history showed no version made during the run (`docs/evidence/orphans_dev.txt`, `postmortems/2026-12-19-drill-1-rehearsal-stopped-mid-write.md`).
- The lock: a second run is refused while one holds it, and while the tool holds it no run can start (`tests/test_run_lock.py`; a plain kill still releases it, `tests/test_run_pipeline.py`).

## What it cost

- `rejected_rows` has more, smaller partitions (one per source and month). It is a small table read only when investigating, so this does not matter in practice.
- The lock covers pipeline runs and the operations tools, not other programs. A notebook writing to a table while `--delete` runs could lose files it has not committed yet; Iceberg's 24-hour rule exists to prevent exactly that, and this tool trades it for speed, so the runbook says to shut notebooks down first.
- The tool reads the table's folder from the local disk, so it works only for this lab's local warehouse, not for a warehouse on cloud storage.

## What I would do next

The tool's next step is cloud storage: list files through Iceberg's file IO instead of the local disk, so it works for a warehouse on S3.

## Changed since it was first written

- `dev` has its own namespace, `lake.kloudkart_dev`, and the pipeline refuses to run the dev copy against the history tables (`settings.source_path`), so a practice run can no longer replace what Adwoa queries.
- `--delete` holds the run lock for as long as it lists and deletes, instead of checking it once at the start.
