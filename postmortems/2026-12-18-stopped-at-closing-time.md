# Post-mortem: a full run stopped at closing time

**Date of incident:** 18 December 2026
**Kind:** a planned stop of a timed run, recovered by the next full run
**Author:** Irene Djagbley Abbey
**Blameless:** this describes what the system and the runbook allowed, not who made a mistake.

## Summary

The second of a planned series of warm timing runs (`20261218T162515Z`) was stopped with Ctrl+C at closing time, during `apply_corrections`. `order_lines` had just been rebuilt from the exports, so it held the exported discounts without Finance's corrections until the next full run, the next morning. Nobody queried the tables in between. The run log has no row for the stop, the lock was released, and no files were left behind.

## Timeline (UTC)

- **16:25:15** Run `20261218T162515Z` started, straight after the warm run `20261218T155658Z` finished.
- **16:25 to about 16:27** `load_reference` (6 s) and `load_order_lines` (108 s) succeeded and committed.
- **About 16:28** Stopped with Ctrl+C in the terminal, during `apply_corrections`, because the laptop had to be closed.
- **19 December, 11:39** Before the next run: `pgrep` found nothing running, and there was no lock file.
- **19 December, 11:41 to 12:01** Full run `20261219T114127Z` rebuilt every table, corrections included; reconcile clean.
- **19 December, 18:30** `remove_orphan_files.py` found 0 leftover files in `order_lines` and `applied_corrections`.

## What worked

- **The lock was released.** Ctrl+C reached the Python script as a normal interruption, so `run()`'s `finally` block removed the lock.
- **Nothing half-written.** The interrupted `apply_corrections` MERGE never committed and left no files.
- **The next run put everything right,** because every stage replaces what it wrote.

## What did not work

- **No run-log row for the stop.** Ctrl+C in the terminal goes to every program started there, so Spark stopped at the same moment as the Python script, and the `stopped (Ctrl+C)` row could not be written. The run log shows only the two stages that finished.
- **`order_lines` was left without the corrections overnight.** A stop between `load_order_lines` and `apply_corrections` always does this. Nothing warned at the time; `reconcile` would have caught it (`applied_corrections_not_in_order_lines` above 0) if anyone had run it before the next full run.

## Changes

- **`run_pipeline.py`:** if the stop row cannot be written because Spark has already stopped, the runner no longer fails again: it writes the stop to `/home/jovyan/lake/stopped_runs.log` (run, stage and time) and still releases the lock. Owner: Irene Djagbley Abbey. Date: 19 December 2026.
- **Runbook, section 6:** stop a run between stages when it can be avoided; after any stop, run `--from-stage reconcile` (or restart from the stopped stage) before anyone uses the tables; if a run stops after `load_order_lines`, rerun from that stage. Owner: Irene Djagbley Abbey. Date: 19 December 2026.
