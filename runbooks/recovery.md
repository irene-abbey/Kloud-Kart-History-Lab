# Runbook: Kloud Kart history pipeline

For whoever is on call. You do not need to have read the code. Follow the steps in order, and type the commands exactly as written.

Owner: Irene Djagbley Abbey (DE-NSP Group 3). Written before the drills, on 14 December 2026.

## 1. What this pipeline does, in one paragraph

It reads two years of Kloud Kart's raw exports (orders, two clickstream platforms, products, promotions and Finance's corrections), cleans them, and writes curated Iceberg tables that the analyst Adwoa queries. The last table, `promo_performance`, has one row per promotion with its results, its baseline and its lift. Seven stages run in this fixed order, from one script, `run_pipeline.py`:

1. `load_reference`: products and promotions.
2. `load_order_lines`: order exports into `order_lines`.
3. `apply_corrections`: Finance's discount corrections, applied to `order_lines`.
4. `load_events`: both clickstream platforms into `events`.
5. `reconcile`: checks every table adds up. If it fails, nothing after it runs.
6. `build_promo_performance`: the promotion report.
7. `maintain_tables`: combines small files and forgets old table versions. Changes no rows.

Every stage replaces what it wrote before. Running a stage twice gives the same result as running it once; it never adds rows twice. The one dependency: `load_order_lines` puts back the exported discounts, so `apply_corrections` must run after it (the runner always does; run on its own, the stage refuses without `--without-corrections`).

## 2. Where things are

- **Code:** `work/jobs/` in the repo, which is `/home/jovyan/work/jobs` inside the container.
- **Raw exports (read-only, never change, move or delete anything here):** `/home/jovyan/data/history` (full) and `/home/jovyan/data/dev` (2% copy).
- **Curated tables:** Iceberg catalog `lake`, namespace `kloudkart`, stored in `/home/jovyan/lake/warehouse`.
- **Run log:** table `lake.kloudkart.run_log`, one row per stage per run.
- **Rows left out, with the reason:** table `lake.kloudkart.rejected_rows`.
- **Spark UI while a run is going:** http://localhost:4040. After a run: start the history server (section 9) and open http://localhost:18080.

## 3. Start a run

From PowerShell, in the repo folder:

```
docker compose ps
```

The `spark` service must say running. If not: `docker compose up -d`, and wait until it does.

Before a whole-history run, make sure no other Spark program is holding memory in the container. A notebook's Spark session left open once pushed a full run over the 6 GB limit and it was killed (`postmortems/2026-12-18-out-of-memory-kill.md`). Shut down any notebook kernel in JupyterLab (Kernel, then Shut Down Kernel), then:

```
docker compose exec spark pgrep -af "ipykernel|SparkSubmit"
```

It must list nothing. Killing the kernel's process is not enough: Jupyter starts a new one.

Open a shell in the container and go to the jobs folder:

```
docker compose exec spark bash
cd ~/work/jobs
```

The prompt must end in `~/work/jobs$`. Then one of:

- **Whole history, all months:** `spark-submit run_pipeline.py --dataset history`
- **One month only** (for example after a month is exported again): `spark-submit run_pipeline.py --dataset history --month 2025-11`
- **Restart from a failed stage:** `spark-submit run_pipeline.py --dataset history --from-stage load_events`
- **Rebuild the curated tables only, without the checks and the report:** `spark-submit run_pipeline.py --dataset history --to-stage load_events`, then `--from-stage reconcile` to check them and build the report. Used to time the rebuild on its own; a normal run does both.
- **Practice on the small copy:** `KK_NAMESPACE=lake.kloudkart_dev spark-submit run_pipeline.py --dataset dev`. The dev copy writes to its own tables in `lake.kloudkart_dev`, so a practice run never touches the history tables Adwoa queries. The pipeline refuses to run `dev` without that setting, and `history` with it.

How long a healthy run takes, measured on the timed code (`d69b266`) and on `5cef1b5` on 20 December 2026, with earlier runs for the busy-laptop case (`docs/runtime_report.md`; every run's stage times in `docs/evidence/run_log_final.md` and `run_log_final_code.md`):

- **Whole history, all stages:** about 20 to 22 minutes on a quiet laptop (19 min 41 s to 21 min 47 s on 20 December); two runs on a busy afternoon took about 28 and 30 minutes. Per stage: `load_reference` 10 s, `load_order_lines` 1 min 30 s to 2 min 6 s (up to 2 min 30 s on a busy laptop), `apply_corrections` 22 to 29 s, `load_events` 13 min 14 s to 15 min 10 s, `reconcile` 1 min 43 s to 2 min, `build_promo_performance` 1 min 30 s to 2 min 5 s, `maintain_tables` 20 s.
- **One month (`--month`):** `load_order_lines` 34 to 44 s and `load_events` 48 to 59 s. `reconcile` checks that month's event ids (every other check still covers whole tables), the report rebuilds only the promotions whose hours or baseline hours touch the month, and `maintain_tables` is skipped (logged as `skipped (month run)`); the next full run does it. Measured time for the whole month run: 2 min 53 s to 3 min 23 s.
- **Dev copy, all stages:** about 4 minutes.

## 4. Check that it worked

A run worked only when all three of these are true:

1. The last line printed is `Run <run_id> finished: every stage succeeded.`
2. `echo $?`, typed straight after the run and before anything else, prints `0`. Pressing Ctrl+C first changes this number, so type it immediately.
3. The run log shows every stage as `succeeded`:

```
cat > /tmp/check_log.py <<'EOF'
import sys
sys.path.insert(0, "/home/jovyan/work/jobs")
import settings
spark = settings.get_spark("check_log")
spark.sql(f"SELECT run_id, stage_no, stage, status, ROUND(seconds) AS seconds, counts, error FROM {settings.RUN_LOG_TABLE} ORDER BY run_id DESC, stage_no LIMIT 14").show(truncate=False)
spark.stop()
EOF
spark-submit /tmp/check_log.py
```

The `reconcile` row's counts must show every `repeated_`, `unknown_` and `zero_discount` count as 0, `applied_corrections_not_in_order_lines` and `corrected_lines_not_in_applied` as 0, `order_lines_plus_rejected` equal to `raw_orders`, `events_plus_rejected` equal to `raw_events`, and `corrections_applied_plus_rejected` equal to `raw_corrections`.

On the full history generated for `COHORT=cohort_1`, a correct run gives: order lines 5,089,479 loaded and 220,811 rejected; events 107,493,310 loaded and 430,078 rejected; corrections 1,884 applied and 7 rejected; 74 promotions, and `reconcile` reports 35,637 reseller order lines. A one-month run of November 2025 (the month sent twice) gives: order lines 441,589 raw, 220,838 loaded and 220,751 rejected; events 4,670,547 raw, 4,670,547 loaded and 0 rejected; corrections 1,884 applied and 7 rejected; 7 promotions rebuilt; its `reconcile` row still shows the full-history totals above. For another month the loaded counts differ, but raw must equal loaded plus rejected. If the raw exports have not changed, any other number means something is wrong: do not let anyone use the tables, and go to section 7.

## 5. Healthy, stuck or dead

- **Healthy:** the terminal prints a `Stage ... succeeded` line as each stage ends, and the Spark UI (http://localhost:4040, Jobs tab) shows tasks finishing. `docker stats` (in a second PowerShell window) shows the spark container using CPU.
- **Stuck:** no new `Stage` line for more than twice that stage's normal time (section 3), the Spark UI shows the same tasks with no progress, and `docker stats` shows CPU near 0%. Stop it (section 6), then restart from that stage.
- **Dead:** the terminal is back at the prompt with no `finished` line, or the run log's last run has a stage that is missing, `failed`, `not run (earlier stage failed)`, `stopped (Ctrl+C)` or `stopped (killed)`. Go to section 7.
- **Killed for memory:** `echo $?` prints `137`. The container ran out of its 6 GB. Restart from the stage that died; if it dies again at the same place, do not retry a third time: record it and tell the owner.

## 6. Stop a run safely

- In the terminal running it, wait for the next `Stage ... succeeded` line when you can, so the run stops between stages, then press **Ctrl+C once** and wait for the prompt. If a run stops after `load_order_lines` and before `apply_corrections` has finished, `order_lines` holds the exported discounts without Finance's corrections: rerun from `load_order_lines` before anyone uses the tables (`postmortems/2026-12-18-stopped-at-closing-time.md`). After any stop, run `spark-submit run_pipeline.py --dataset history --from-stage reconcile` (or restart from the stopped stage) before anyone uses the tables: reconcile shows whether the tables still agree.
- If it does not stop within a minute, from PowerShell: `docker compose exec spark pkill -f run_pipeline.py` (a plain kill: the runner turns it into a normal exit and removes its lock)
- Then check nothing is still running: `docker compose exec spark pgrep -af run_pipeline.py` prints nothing. (Search for `run_pipeline.py`, not `spark-submit`: once started, the Java process no longer has `spark-submit` in its name, so that search finds nothing even while a run is going.)

**The run lock.** While a run is going, it holds `/home/jovyan/lake/pipeline.lock`, which says which run it is. A second run refuses to start, and `rollback.py` and `remove_orphan_files.py --delete` refuse to change anything, with the message `A pipeline run holds the lake`. They also hold the lock while they work (as does `maintain_tables.py` run on its own), so no run can start meanwhile; a run started then refuses with the same message, naming the tool. A run that ends, fails, is stopped with Ctrl+C or with a plain `pkill` removes the lock itself. A run killed outright (`pkill -9`, the machine switched off) cannot, so the lock stays behind. Then, and only after the check above shows nothing running, remove it:

```
docker compose exec spark rm /home/jovyan/lake/pipeline.lock
```

Stopping mid-write is safe for the curated tables. Each table changes in one commit: until the commit, readers see the previous version; after it, the new one. A stop part way through a write leaves that table exactly as it was before the write, plus some unused files on disk (section 7, step 5). A stage that writes more than one table does so in one commit per table: two for the loaders (a curated table, then `rejected_rows`) and three for `apply_corrections` (the MERGE into `order_lines`, then `rejected_rows`, then `applied_corrections`), and two checks can only run after a write (`load_events`' count, and that `apply_corrections`' MERGE took effect); a stop or a failed check there leaves the counts unbalanced, so `reconcile` fails until the stage is rerun. Restart from that stage (section 7).

**Never** run `docker compose down -v`. It deletes the raw exports and every curated table. `docker compose down` without `-v` is safe.

## 7. Recover after a failed or stopped run

1. **Find where it stopped.** Run the run log check (section 4). The stage marked `failed` has its reason in `error`; one marked `stopped (Ctrl+C)` or `stopped (killed)` was stopped by a person or a kill, not by an error, so restart from it. If the run was killed, the stage it was in has no row at all for that run: the stage after the last `succeeded` is the one that was running. A stop that run_log could not take, because Ctrl+C had also stopped Spark, is a line in `/home/jovyan/lake/stopped_runs.log` instead: `docker compose exec spark tail /home/jovyan/lake/stopped_runs.log`.
2. **Read the reason, and fix the cause first** (section 8 lists the pipeline's own stop messages; anything else is an error from Spark or the system, such as out of memory, section 5). Restarting without fixing the cause gives the same failure.
3. **See what state the tables were left in.** For the table the stage writes (section 1), list its history:

```
spark-submit table_history.py order_lines
```

   Compare the last `made_current_at` with the time the failed run started (its `run_id` is its start time in UTC). If the last commit is older than the run, the stopped write never committed: nobody could have seen a half-written result, and the table is as it was before the run. If there is a commit during the run, that stage finished its write before it stopped.
4. **Restart from the failed stage:** `spark-submit run_pipeline.py --dataset history --from-stage <stage>`. Every stage replaces what it wrote, so rerunning a stage whose write did finish is also safe. Then check the run as in section 4. `reconcile` must pass.
5. **Clean up what the stopped run left on disk.** Only when no run is in progress (section 6), and no notebook is writing to the lake: the run lock guards against pipeline runs only, so shut down any notebook kernel first. `--delete` refuses while the run lock exists; after a killed run, remove the lock first, as section 6 says. First list, then delete:

```
spark-submit remove_orphan_files.py events
spark-submit remove_orphan_files.py events --delete
```

   These are files no table version refers to, so deleting them changes no rows. Do it for the table the stopped stage was writing. Finding 0 files is normal when the stop came before the stage started writing (for `load_events`, its last minutes); run the list after every stop anyway (`postmortems/2026-12-19-drill-1-rehearsal-stopped-mid-write.md`).

## 8. What each message means and what to do

- **`Schema contract failed for <file>`** (any load stage): a raw file's columns or types match no known version. The message lists the differences. Do not change the raw file. If the new layout is expected (the source system changed), add it as a new version in `schemas.py` once its meaning is confirmed, then restart from that stage. Until then the pipeline must stay stopped: running on would produce wrong numbers silently. The message compares the file with every known version; read the comparison with the newest one (for orders, `text_customer_id`), whose differences are the change (`postmortems/2026-12-20-drill-2-rehearsal-changed-column.md`).
- **`Missing file` / `No Parquet files found under`**: the export is missing or the `--dataset` is wrong. Check the path in the message.
- **`<n> events arrived in a folder outside their month's reading window`** (`load_events`): some events were delivered more than `MAX_FOLDER_LAG_DAYS` days late. Raise that number in `settings.py` above the lateness reported, then restart from `load_events`.
- **`<n> order lines carry a value the pipeline does not know` / `<n> events carry a value ...`** (`load_order_lines`, `load_events`, `Stopped before writing`): rows came with a status, channel or event type that is not in `schemas.py`, so the source has probably added one (the quiet form of Drill 2: the schema is unchanged, the meaning is not). Nothing was written. Ask the source team what the new value means; add it to `KNOWN_STATUSES`, `KNOWN_CHANNELS` or `EVENT_TYPE_NAMES` only once you know which group it belongs to, then rerun from the stage.
- **`<n> of <m> order lines are priced over 10 times away from their product's list price, or discounted by more than their value`** (`load_order_lines`, `Stopped before writing`): more than 1% of lines look like prices in another unit (pesewas for cedis) or discounts in another meaning (a percentage for an amount). Nothing was written. Compare a few lines in the export with the product list, ask the source team, and do not change the threshold in `settings.py` to get past it.
- **`No order line belongs to the reseller account`** (`reconcile`, full runs): the reseller's customer id no longer matches any order line, so its bulk orders would count as promotion sales. Check `schemas.RESELLER_CUSTOMER_IDS` against the orders with the data owner before the report is used.
- **`No ... passed the checks ... Stopped before writing`**: every row was rejected, so nothing was written. Look at `rejected_rows` for that source to see the reason; usually the wrong month or dataset.
- **`No products` / `products have no id, no category or no list price` / `product ids appear more than once` / `promotions have a missing or unreadable time` / `promo codes appear more than once` / `... in promotions.csv`** (`load_reference`, always `Stopped before writing`): a reference file is wrong. Nothing was written. Send the message to whoever sends the reference files; do not edit the file yourself.
- **`<n> promotions don't start and end on the hour`** (`build_promo_performance`): a promotion's times in the calendar are not on the hour, so hourly sums would be wrong. Nothing was written. Same as above.
- **`promo_performance has <n> rows for <m> promotions`** (`build_promo_performance`): the report lost or doubled a promotion. Before writing, nothing was written; `after the merge` (a month run), the table changed: rerun the full report with `--from-stage build_promo_performance`.
- **`... counts do not add up`** (a load stage): raw rows do not equal loaded plus rejected. For order lines and corrections this is checked before writing (`Stopped before writing`); for events, after. Restart from that stage; if it fails again, stop and tell the owner.
- **`Reconciliation failed: ...`** (`reconcile`): a table is wrong, so rerunning `reconcile` alone fails again. Do not build the report. Restart from the earliest stage that wrote what a failed check covers, then let the run continue:
  - `order_lines_plus_rejected`, `repeated_order_line_keys`, `order_lines_unknown_product`, `order_lines_unknown_promo_code`: from `load_order_lines` (the corrections are reapplied after it).
  - `corrections_applied_plus_rejected`, `applied_corrections_not_in_order_lines`, `corrected_lines_not_in_applied`, `promo_lines_zero_discount`: from `apply_corrections`. This is what a rollback of `order_lines` past the corrections looks like (`postmortems/2026-12-19-own-drill-bad-rollback.md`).
  - `events_plus_rejected`, `repeated_event_ids`: from `load_events`.
  If it fails again, stop and tell the owner. `reseller_order_lines` is checked on full runs: on the full history it is in the tens of thousands (the reseller account, ADR-001), and 0 stops the run, because the reseller rule would then match no one (section 8). `purchases_without_order` and `orders_without_purchase` are reported only and never fail a run; if either is above 0, look at the matching events and order lines before trusting a promotion's orders.
- **`Only <n> of <m> corrections show in order_lines after the MERGE`**: restart from `apply_corrections`.
- **`<table> had <n> rows before maintenance and <m> after`**: stop. Roll the table back to its snapshot from before maintenance (section 10) and tell the owner.

## 9. Look at a finished run in the Spark UI

From PowerShell: `docker compose --profile history up -d spark-history`, then open http://localhost:18080. Each run is listed by its application name (`run_pipeline`) and start time.

## 10. Roll a table back to an earlier version

Every change to `order_lines`, `events`, `rejected_rows` and `run_log` is kept as a snapshot for 30 days (at least the last 10). `products`, `promotions`, `applied_corrections` and `promo_performance` are replaced whole by each run (create or replace), which starts their history again, so expiry keeps only their versions since the last run: 1 to 3 on the dev copy (`docs/evidence/expiry_dev.txt`). They are rebuilt from the reference files and the other tables, so to undo a bad version of one of them, rerun its stage rather than roll it back.

**Safe to roll back when:** a stage wrote wrong data and you have a snapshot from before it, and no run is in progress.
**Not safe when:** a run is in progress (`rollback.py` refuses while the run lock exists, section 6); or the snapshot you want is from before a later correct change you still need (rolling back undoes every change after it, including corrections); or the table is `rejected_rows` or `run_log` alone without the table it belongs to (they must match their curated table). In those cases, rerun the stage instead: it rebuilds the table correctly.

1. List the table's snapshots with `table_history.py` (section 7, step 3) and choose the `snapshot_id` from just before the bad change.
2. Check what it holds before using it, for example: `SELECT COUNT(*) FROM lake.kloudkart.order_lines VERSION AS OF <snapshot_id>`.
3. Roll back. Run it first without `--confirm`: it prints the snapshot the table is on now and the one it would return to, and changes nothing. Then run it again with the table name repeated after `--confirm`:

```
spark-submit rollback.py order_lines <snapshot_id>
spark-submit rollback.py order_lines <snapshot_id> --confirm order_lines
```

4. Restart the pipeline from the stage after the one that wrote that table, so everything built on it is rebuilt, and check as in section 4.

## 11. Read a table as it was before a change

Without changing anything: `SELECT ... FROM lake.kloudkart.order_lines VERSION AS OF <snapshot_id>` or `... TIMESTAMP AS OF '2026-12-14 13:56:00'`. For Finance's corrections there is a ready tool: `spark-submit corrections_before_after.py` finds the corrections' MERGE in `order_lines`' history and prints, per promotion, the discount and the delivered revenue net of discount before and after it.

## 12. Never

- `docker compose down -v`.
- Change, move or delete anything under `/home/jovyan/data`.
- Delete files in `/home/jovyan/lake/warehouse` by hand. Use `remove_orphan_files.py`, and only as in section 7.
- Commit `.env` or any CSV to the repo.
