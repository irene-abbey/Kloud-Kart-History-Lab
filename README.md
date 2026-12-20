# Kloud Kart history: two years of promotions, curated

Lab 05A, Data Engineering track, AmaliTech NSS (DE-NSP Group 3). Irene Djagbley Abbey.

Kloud Kart's analyst Adwoa has a Pandas script that answers "did the promotion work?". On the full two-year history it runs out of memory and is killed before it prints a line. This project replaces it with PySpark batch jobs that clean two years of raw exports into Iceberg tables Adwoa can query, and a table, `promo_performance`, with one row per promotion: its results, a fair comparison with ordinary weeks, and whether the comparison can be trusted.

## Deliverables

1. **Data diagnosis:** [`docs/data_findings.md`](docs/data_findings.md). 17 problems in the raw exports (findings 1 to 15 ranked by danger to the promotion decision; 16 and 17 found later and numbered after them), what looked wrong but isn't, and the row reconciliation. Evidence in [`work/notebooks/explore.ipynb`](work/notebooks/explore.ipynb).
2. **A working pipeline:** [`work/jobs/`](work/jobs). Seven stages run from one script, `run_pipeline.py`. Every raw row ends up either in a curated table or in `rejected_rows` with its reason.
3. **Decision notes:** [`docs/decisions/`](docs/decisions). Six ADRs: what counts as a promotion's sale (purchase time, delivered revenue, the reseller), the baseline and reliability, the table layout, duplicates and corrections, whether distributed processing is justified (tested against DuckDB), and uneven work across tasks.
4. **Measurement report:** [`docs/runtime_report.md`](docs/runtime_report.md). The Pandas baseline against Spark, timings against the targets, peak memory, and each tuning change with its before and after.
5. **Memo to Nana:** [`docs/memo_to_nana.md`](docs/memo_to_nana.md). One page, in her language.
6. **Improvement beyond the brief:** [`docs/improvement.md`](docs/improvement.md).

Operations: [`runbooks/recovery.md`](runbooks/recovery.md) tells whoever is on call how to start, check, stop and recover a run. [`postmortems/`](postmortems) holds six post-mortems:

- **Rehearsals of the brief's two drills**, which the instructor runs unannounced: a job stopped part-way through a write (Drill 1, on the dev copy), and a changed column in a new export (Drill 2, on a scratch copy).
- **A real incident that matches Drill 1:** a full run killed for running out of memory in `load_events`.
- **A run stopped at closing time.**
- **Two drills of our own:** a rollback that went too far, and the same month reprocessed twice.

Each instructor drill will get its own post-mortem within a day of it.

## Folder layout

- `work/jobs/`: the pipeline. One file per stage, `run_pipeline.py` to run them in order, and shared code: `settings.py` (paths, table names, history period, the Spark session), `schemas.py` (every source's schema, the schema contract, and the values every stage shares, such as order statuses and reject reasons) and `tables.py` (the tables jobs append to or partly replace, the mid-lab changes to them, and how rejected rows are stored). Operations tools used by the runbook: `table_history.py` (a table's versions and layout), `rollback.py`, `remove_orphan_files.py`, `corrections_before_after.py` (the corrections' effect, by time travel), `compare_promo.py` (own drill 3) and `export_run_log.py`.
- `tests/`: unit tests, run with `pytest`; `.github/workflows/ci.yml` runs them and the style checks on every push.
- `work/notebooks/`: the exploration notebook behind the data findings. Six saved outputs, in five cells, that printed individual customers' ids or rows were cut before commit, each marked where it was. Those cells have since been changed to leave ids out (dropped, counted, or shown with each digit as 9) and were not rerun, so a rerun prints no customer id.
- `SETUP.md`: the lab's own setup guide, kept as supplied. Where it says ADRs and reports go in `work/`, this repository keeps them in `docs/`, `runbooks/` and `postmortems/` instead, outside the container's folder.
- **Evidence from the container:** `docs/` is not mounted in the containers, so scripts that save evidence write to `work/` (the default `--out` of `export_run_log.py` and the experiments), and the file is then moved into `docs/evidence/` from PowerShell, for example `Move-Item work\run_log_final_code.md docs\evidence\`. Each experiment's block is stamped with the time it ran.
- `work/experiments/`: the measured experiments behind the runtime report and ADR-003, ADR-005 and ADR-006 (file layout, shuffle and adaptive execution, DuckDB on the analyst's laptop, and the Drill 2 rehearsal). They read the curated tables or raw exports and change neither. How code finds the shared modules: the jobs are run from `work/jobs`, so Python finds `settings.py` and the rest beside them; the experiments and the tests live elsewhere, so each adds `work/jobs` to its import path in one line (the tests in `tests/conftest.py`).
- `docs/`: the written deliverables, with run evidence in `docs/evidence/`.
- `runbooks/` and `postmortems/`: as above.
- `ruff.toml`, `requirements.txt`, `requirements-dev.txt`, `work/experiments/requirements.txt`, `.python-version`: style rules and exact versions; `image-environment.txt` records the Spark image's whole environment.
- Not in the repo: the raw exports (Docker volume `kk-data`), the Iceberg warehouse (volume `kk-lake`), `.env`, and any CSV.

## The pipeline

1. `load_reference`: products and the promotion calendar.
2. `load_order_lines`: 25 monthly order exports; keeps the latest export of each order line.
3. `apply_corrections`: Finance's discount corrections, applied with a MERGE; each corrected line records Finance's reason.
4. `load_events`: both storefront platforms; one set of event names, prices in cedis, guests marked one way, repeated events removed.
5. `reconcile`: checks every table adds up and refers to things that exist. If it fails, no report is built.
6. `build_promo_performance`: the promotion table.
7. `maintain_tables`: combines small files and expires old table versions. Changes no rows.

Each stage's result goes to the `run_log` table as it finishes. A failed stage stops the run and exits with code 1; `--from-stage` restarts from it. Every stage replaces what it wrote before, so running it twice gives the same result (reloading order lines needs `apply_corrections` after it: the runner always runs it, and `load_order_lines` run on its own refuses to start without `--without-corrections`): every complete full and one-month run since 18 December gave the same counts, each checked by `reconcile` (`docs/evidence/run_log_final.md` and `run_log_final_code.md`). Order lines and corrections check their counts before writing; `load_events` checks its count after writing, because counting the clean events first would read all 107 million a fourth time, so a failed event count leaves the events table written and `reconcile` failing until the stage is rerun (runbooks/recovery.md, section 6).

**Requirement changes during the lab**, both applied to the existing tables by `tables.evolve_tables`, which rewrites no data and leaves every earlier version readable:

- Finance: every corrected line says why. `order_lines` gained a `correction_reason` column (`ALTER TABLE ... ADD COLUMN`), filled by the corrections' MERGE (ADR-004).
- Adwoa: questions by day over the last 90 days. `events` moved from month to day partitions by partition evolution; months written before keep their old layout until a run rewrites them (ADR-003). `table_history.py events` lists the data files by the partitioning they were written with.
- Evidence, from the first run on the changed tables (`20261219T225611Z`, November 2025): `docs/evidence/midlab_month_run.txt` (both changes applied, every check passed), `midlab_events_layout.txt` (the other months' 24 month files untouched beside November's 30 new day files), `midlab_order_lines_layout.txt` and `midlab_reasons.txt` (all 1,884 corrected lines carry Finance's reason). The corrections' before and after, by time travel, are in `corrections_before_after.txt`.

## Setup

Prerequisites: Docker Desktop with WSL2 (Windows) or Docker Engine with Compose v2, about 8 GB of free memory and 12 GB of free disk. The lab's `docker-compose.yml`, `spark-defaults.conf`, `generate_history.py` and `analyst_promo_report.py` come from the module resources and are kept unchanged.

1. Copy the settings file (PowerShell: `copy .env.example .env`; bash: `cp .env.example .env`), then set `COHORT` and a `JUPYTER_TOKEN` of your own. `.env` is never committed. Every result here comes from `COHORT=cohort_1`; another cohort gives different counts. The cohort, the generator's seed and the raw counts to expect are also recorded in [`source_data.txt`](source_data.txt).
2. Start the environment: `docker compose up -d`, then `docker compose ps`: `spark` must be running.
3. Generate the full history (20 to 40 minutes, once): `docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'`. For a small practice copy, add `--scale 0.02` and use `--out /home/jovyan/data/dev`.
4. After the first full run, `reconcile` must report `raw_orders` 5,310,290 and `raw_events` 107,923,388 for `cohort_1`. Any other count means a different cohort or an incomplete generation.

## Running it

Before a whole-history run, shut down any notebook kernel and check that `docker compose exec spark pgrep -af "ipykernel|SparkSubmit"` lists nothing (`runbooks/recovery.md`, section 3).

```
docker compose exec spark bash
cd ~/work/jobs
spark-submit run_pipeline.py --dataset history
```

- One month only: `spark-submit run_pipeline.py --dataset history --month 2025-11`.
- The 2% practice copy, in its own tables: `KK_NAMESPACE=lake.kloudkart_dev spark-submit run_pipeline.py --dataset dev`.
- Restart from a failed stage: `--from-stage <stage>`. Rebuild the curated tables only: `--to-stage load_events`.
- Access while running: JupyterLab at `http://localhost:8888`, pasting your `JUPYTER_TOKEN` at the login prompt (a token in the address would stay in the browser history), and the Spark UI at `http://localhost:4040`. The compose file passes `JUPYTER_TOKEN` to the container through `environment:`, as the course bundle does, so `docker inspect` shows it: use a token for this lab only and keep the ports on this machine.
- Stop the environment: `docker compose down`. Never add `-v`: it deletes the generated data and every curated table.
- Checking a run, recovering from a failure and rolling a table back: [`runbooks/recovery.md`](runbooks/recovery.md).

Versions: Python and the libraries the jobs import are pinned in `.python-version` and `requirements.txt` (at the image's versions; the image's whole environment is recorded in `image-environment.txt`, which is not an install file); PySpark comes with the image's Spark, so it is not listed there, and `requirements-dev.txt` pins it at the image's version (`pyspark==4.1.2`), so an install outside the image, as the tests use, gets the same Spark. Spark 4.1 and Iceberg runtime 1.11.0 (image `quay.io/jupyter/pyspark-notebook:2026-07-13`), catalog `lake` (Hadoop type). The Spark container is limited to 4 CPUs and 6 GB.

## Testing

- **Every run:** `reconcile` checks that every raw row is in a curated table or rejected with a reason, that keys are unique, and that every order line refers to a known product and promotion. If a check fails, the report is not built.
- **Unit tests:** `pip install -r requirements-dev.txt`, then `pytest` from the repository root (needs Java). They cover the rules that decide what is kept and how runs behave: export ranking, corrections, event cleaning, the reseller, one-month runs, the run lock and stage selection.
- **Style:** `ruff check .` and `ruff format --check .` (rules in `ruff.toml`).
- **A change:** run the pipeline on the 2% copy first (about 4 minutes), then on `history`.

## Results, full history

- 5,310,290 raw order lines: 5,089,479 curated, 220,811 rejected, all of them November 2025's first export, superseded by the second (data findings, finding 1). A November month run rejects 220,751 of them: exports do not end exactly at midnight (finding 15), so the other 60 superseded lines are dated outside November and belong to the neighbouring months' runs.
- 107,923,388 raw events: 107,493,310 curated, 430,078 rejected (429,495 repeated copies, 583 outside the history period).
- 1,891 corrections: 1,884 applied, 7 rejected (5 refunds for orders that don't exist, 2 copies).
- 74 promotions, 60 with enough data to judge (14 marked unreliable in the table, 12 of them because over half their revenue was still pending at export); the 60 took GHS 213.5 million more than the same hours in ordinary weeks against GHS 52.2 million of discounts, with the reseller account set aside (ADR-001).
- Targets, over the five full and four month runs of 20 December: rebuilding the curated history takes 16 min 11 s to 17 min 35 s (target 20 minutes) and one month 2 min 7 s to 2 min 42 s (target 3 minutes), each run's wall-clock time less the stages after the rebuild. A whole run, with the checks, the report and maintenance, takes 19 min 41 s to 21 min 47 s, and 2 min 53 s to 3 min 23 s for one month (`docs/runtime_report.md`).

## Tested on

- **Submitted code: commit `eafe0b8`** (20 December 2026) and the documentation commit after it. A full run `20261220T221932Z` (21 min 19 s; rebuild 17 min 9 s) and a one-month run `20261220T224057Z` (3 min 36 s; rebuild 2 min 18 s) on it: every stage succeeded, `reconcile` passed with the same counts as every earlier run, the new events check rejected nothing and no price was out of range, and the new pending rule left 60 of 74 promotions reliable (`docs/evidence/head_runs_2026-12-20.txt`). The 52 unit tests and the style checks pass.
- **Last commit timed before the final reviews: `5cef1b5`** (20 December 2026). A full run `20261220T202019Z` (19 min 41 s) and a one-month run `20261220T204002Z` (3 min 23 s) on its code, made just before it was committed: every stage succeeded, `reconcile` passed with the same counts as every earlier run, and the stops for unknown values and out-of-range prices did not fire on the full history (`docs/evidence/final_commit_runs.txt`). The commits after it are covered by the run on the submitted commit (top bullet).
- **Timed runs: commit `d69b266`** (20 December 2026). Runs on it, from one command, the first straight after the containers restarted: full runs `20261220T110740Z` (cold), `20261220T112836Z`, `20261220T115022Z` and `20261220T121130Z`, and one-month runs `20261220T123310Z`, `20261220T123612Z` and `20261220T123905Z`. Every stage succeeded, reconcile passed, and the counts matched every earlier run (`docs/evidence/final_runs.txt`, `docs/evidence/run_log_final_code.md`). The 90-day layout query and the task-spread run were taken on the same tables straight afterwards.
- **After the timed runs**, review commits on 20 December changed code without changing any count of the tables: messages and names, the run lock taken through one context manager, the order-line and correction counts checked before writing, the namespace created with the tables, the reseller id moved to `schemas.py` and checked by `reconcile`, stops for unknown values and out-of-range prices, lift for cart adds and purchases, and `promo_summary.py`. They pass the unit tests and the style checks, and were run on that code: a full run of the dev copy (`20261220T194936Z`, every stage succeeded, reconcile passed), the history from `reconcile` on (`20261220T195302Z`: reconcile passed with the same counts as every earlier run and 35,637 reseller order lines; 74 promotions rebuilt, 72 reliable); `docs/evidence/review_runs_2026-12-20.txt` (the one-month rebuild in that file, whose last lines were not captured, is replaced as evidence by the complete month run `20261220T224057Z`, top bullet). The load stages on the full history were then rerun on the final commit (first bullet).
- **Earlier timed runs:** 18 December on commit `1b0f97a`, 19 December on `543cd18` and `8443193`, before the mid-lab change; run ids and times are in `docs/runtime_report.md`, and every history run's stage times up to 19 December in `docs/evidence/run_log_final.md`.
- **The mid-lab change and the experiments** ran on the history tables while they held both layouts, on 19 and 20 December (`docs/evidence/`). The dev-copy runs of 19 December are in `docs/evidence/run_log_dev.md`.
- **Errata for commit messages:** two commit messages describe less or more than the commit holds: `8be6085` added only `docs/evidence/run_log_dev.md`, and its message describes the change made in `68f76eb`; `036d292` also names the 18 December commit in this README and in the runtime report. Commit messages before 15 December, and `31d10de` on 15 December, do not use the `type: description` form. Pushed history is not rewritten.
- The promotion figures are from `promo_performance` as run `20261220T221932Z` left it: 74 promotions, 60 reliable (`docs/evidence/promo_summary.md`).

## Tables

All tables are in the Iceberg catalog `lake`, namespace `kloudkart`. Rows missing a value the pipeline requires go to `rejected_rows` instead; the required values are the checks in each loader's `reject_reason`. The lists below give every column that is empty by design, and what an empty value means there. Descriptive columns the pipeline does not check, such as `city`, `device` and `referrer`, are kept as received.

- **`order_lines`:** one row per order line (key: `order_id` + `line_no`), 5,089,479 rows, split by month of `order_ts`. Only `promo_code` and `correction_reason` can be empty: 4,764,182 lines were bought without a promotion, and only the 1,884 lines Finance corrected have a reason.
- **`events`:** one row per storefront event (key: `event_id`), 107,493,310 rows, split by day of `event_ts` (by month before the mid-lab change). Empty values: `customer_id` for guests (finding 8); `product_id` and `price_ghs` for searches only; `order_id` on every event that is not a purchase; `app_version` everywhere except the Android and iOS apps.
- **`products`:** one row per product (key: `product_id`), 1,200 rows.
- **`promotions`:** one row per promotion (key: `promo_code`), 74 rows.
- **`promo_performance`:** one row per promotion (key: `promo_code`), 74 rows, built by the rules in ADR-001. `orders` counts orders with a delivered or pending line; `revenue_ghs` counts delivered lines only, with pending revenue in its own column, `pending_revenue_ghs`. The two measures cover different lines on purpose (ADR-001), so neither should be divided by the other. Both leave out the reseller account, shown apart in `reseller_orders` and `reseller_revenue_ghs`. `reliability_note` is empty for the 72 reliable promotions. `overlaps_with` lists promotions running in the same hours on the same products. Lift against the baseline weeks is given for every step of the funnel: `lift_views`, `lift_cart_adds`, `lift_purchases`, `lift_orders` and `lift_revenue`, each next to its baseline. `work/jobs/promo_summary.py` sums the table per category into `docs/evidence/promo_summary.md`, the source of the memo's figures. FS2410A has no baseline: it started six days into the history, so it is marked unreliable.
- **`rejected_rows`:** one row per raw row left out, with `source`, `reason` and the original row as JSON, 650,896 rows. Each run replaces a source's rows; older versions expire with the snapshots after 30 days. The rows hold customer ids, so the table stays inside the lake and is never exported, and the current rows are kept 90 days after the run that wrote them, for Finance and the data owners to review; after that a source's rows are deleted (`DELETE FROM lake.kloudkart.rejected_rows WHERE source = ...`) unless an open question still needs them. Owner: Irene Djagbley Abbey; first clean-up by 31 March 2027.
- **`applied_corrections`:** one row per correction applied (key: `order_id` + `line_no`), with the discount and reason it set; `reconcile` checks `order_lines` against it.
- **`run_log`:** one row per stage per run (key: `run_id` + `stage`), with its status, counts and, if it failed, a short error.