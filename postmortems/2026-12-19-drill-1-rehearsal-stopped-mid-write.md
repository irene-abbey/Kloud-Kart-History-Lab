# Post-mortem: rehearsal of the brief's Drill 1, a job stopped part-way through a write

**Date of rehearsal:** 19 December 2026
**Kind:** planned rehearsal on the dev copy (`lake.kloudkart_dev`), before the instructor's unannounced drill
**Author:** Irene Djagbley Abbey
**Blameless:** this describes what the system and the runbook allowed, not who made a mistake.

## Summary

A dev run was stopped while `load_events` was writing the curated `events` table. The table's own history shows that the stopped write never committed, so a reader could only ever have seen the previous version. The stopped write had left 23 data files (30.2 MB) that no version refers to; `remove_orphan_files.py` listed them, deleted them, and a second listing found none. Rerunning from `load_events` gave the same counts as before, and `reconcile` passed. Impact on Nana's numbers: none; and on the history it would have been none, because nothing half-written was visible.

## Timeline (UTC)

- **22:18:18** First attempt, run `20261219T221818Z`, stopped about 40 s into `load_events`. `remove_orphan_files.py` found 0 files: `load_events` was still reading and shuffling, and writes only near its end. Recovered by run `20261219T221933Z` (every stage succeeded). This showed the stop has to fall inside the write to test what the drill tests.
- **22:28:57** Second attempt, run `20261219T222857Z`, from `load_events`; stopped during the write. The runner printed `Stopped during load_events. Restart with --from-stage load_events` and released the lock.
- **Next minutes** Runbook section 7, step 3: `table_history.py events` showed no commit between the last good one (22:21:54, the maintenance of the recovery run) and the run's start, and none during it (`docs/evidence/drill1_rehearsal_events_history.txt`). The stopped write never became a version.
- **Then** Section 7, step 5: `remove_orphan_files.py` listed 23 files, 30.2 MB, one in each of 23 month folders, all from the stopped write; `--delete` removed them; the next listing found 0 (`docs/evidence/orphans_dev.txt`).
- **22:36:32** Run `20261219T223632Z`, `--from-stage load_events`: 2,165,073 raw events, 2,156,785 loaded, 8,288 rejected, the same as every earlier dev run; `reconcile` passed every check.
- **22:47:06** Run `20261219T224706Z`, a one-month run of November 2025 on the dev copy, not part of the drill. Its `load_events` wrote November's 93,531 events as 30 day files in place of 1 month file: that is the version made at 22:47:58 in the evidence, listed because the table history was read after it (the run_log rows are in the same evidence file).

## What the runbook got right

- **Finding the state from the table's own history** (section 7, step 3) answered the drill's question directly: no commit during the run means no half-written version.
- **The restart hint and the lock:** the runner named the stage to restart from, and the lock was gone, so the recovery run started at once.
- **The clean-up tool** found exactly the stopped write's files, and the re-check proves they are gone.

## What it got wrong

- **It did not say when a stop leaves files.** The first attempt found none and could have been read as proof that stops never leave any. A stop leaves files only during a write, which for `load_events` is its last minutes.

## Contributing factors

- `load_events` spends most of its time reading and shuffling before it writes, so most stops fall before the write.

## Follow-up actions taken

- **Runbook, section 7, step 5:** says that finding 0 files is normal for a stop before the write, and that the list is still worth running after any stop. Owner: Irene Djagbley Abbey. Date: 20 December 2026.
- **The evidence is kept:** the table history and the orphan listings are in `docs/evidence/`. Owner: Irene Djagbley Abbey. Date: 20 December 2026.
