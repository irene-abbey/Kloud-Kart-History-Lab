# Post-mortem: a full history run killed for running out of memory

**Date of incident:** 18 December 2026
**Kind:** real incident, recovered with the runbook. It stands in for Drill 1 (a job killed in the middle of a write): a run died inside `load_events`, and the recovery followed runbook sections 6 and 7.
**Author:** Irene Djagbley Abbey
**Blameless:** this describes what the system and the runbook allowed, not who made a mistake.

## Summary

A full history run (`20261218T143847Z`) was killed by Linux during `load_events` because the Spark container ran out of its 6 GB of memory. A second Spark program, the explore notebook's session, was still running in the same container and holding 2.42 GB. No table was damaged: `events` and `rejected_rows` were exactly as the last good run left them, with no orphan files. After the notebook was stopped, the next full run (`20261218T152542Z`) succeeded and reconcile was clean.

## Timeline (UTC)

- **14:38:47** Run `20261218T143847Z` started (`--dataset history`, all months).
- **14:39 to about 14:41** `load_reference`, `load_order_lines` (82 s) and `apply_corrections` (23 s) succeeded and committed.
- **Shortly after** The terminal printed `Killed` during `load_events`. No stage line for `load_events`.
- **14:43** Noticed in the terminal.
- **14:49** Runbook section 6: `pgrep -af run_pipeline.py` found nothing running. The lock file was already gone.
- **14:50** Runbook section 7: `table_history.py events` showed the newest snapshot from 15 December, 09:33, so the killed write never became part of the table. `remove_orphan_files.py` found 0 orphan files in `events`.
- **14:55** Cause found: `pgrep -af "ipykernel|SparkSubmit"` listed the notebook kernel and its Spark program (`spark.app.name=explore`, up to 4 GB). `docker stats` showed the container using 2.42 GB with no pipeline running.
- **14:58** The notebook's processes were stopped; container memory fell to 440 MB.
- **15:00** 0 orphan files in `rejected_rows`.
- **15:25 to 15:55** Recovery: full run `20261218T152542Z` succeeded, every stage; reconcile clean (every raw row accounted for).

## What happened and why

The full run alone peaks at about 5.5 to 5.9 GiB of the container's 6 GiB (`docker stats` showed 5.48 GiB ten minutes into `load_events` on 19 December). The notebook's Spark session from earlier data checks was still open and holding 2.42 GiB. Together they went over the limit, and Linux killed the largest program, the run's Java side, during the heaviest stage.

Every run that day had printed a warning that pointed at this: `Service 'SparkUI' could not bind on port 4040. Attempting port 4041.` Port 4040 was taken by the notebook's Spark program. Nothing checked for it before a run started.

## What worked

- **Iceberg's all-or-nothing commits.** The half-done `load_events` write never became part of `events`, and it left no files behind. The stages that had finished (`order_lines`, `applied_corrections`) held complete, correct versions.
- **The runbook.** Sections 6 and 7 gave the checks in order: is anything running, what does the table history say, are there orphan files. Each check had a clear expected answer.
- **The run lock released itself.** Linux killed the Java side, but the Python script lived long enough for its `finally` block to remove the lock, so no stale lock blocked the recovery. The lock stays behind only when the Python script itself is killed outright. A review afterwards found that a plain `pkill` (SIGTERM) also stopped Python without running `finally`; the runner now turns SIGTERM into a normal exit, so only `pkill -9` or a power cut can leave the lock.
- **Each stage stands alone.** The recovery could have restarted with `--from-stage load_events`; a full run was used because it also served as a timed run.

## What did not work

- **Nothing checked for a second Spark program** before a full run. The port 4040 warning was printed but easy to miss among Spark's other log lines.
- **Killing the kernel was not enough on its own.** Jupyter restarted the killed kernel straight away (a new process, without Spark). Shutting the kernel down from Jupyter, or restarting the container, is the reliable way.

## Changes

- **Runbook: a check before every full run.** Shut down any notebook kernel (Kernel, then Shut Down Kernel), then confirm with `docker compose exec spark pgrep -af "ipykernel|SparkSubmit"` that nothing is listed. Owner: Irene Djagbley Abbey. Date: 19 December 2026.
- **README, Running it:** the same check, one line, before the full-run command. Owner: Irene Djagbley Abbey. Date: 19 December 2026.
- **`run_pipeline.py` releases the lock on a plain kill (SIGTERM)** as well as on Ctrl+C, with a test; the runbook says so. Owner: Irene Djagbley Abbey. Date: 19 December 2026.
- **Considered, not done:** making `run_pipeline.py` refuse to start while another Spark program runs in the container. Rejected for now: the check above is one command, and a refusal built on process names would be easy to break. Revisit if it happens again.
