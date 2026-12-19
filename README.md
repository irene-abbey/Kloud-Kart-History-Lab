# Kloud Kart history: two years of promotions, curated

Lab 05A, Data Engineering track, AmaliTech NSS (DE-NSP Group 3). Irene Djagbley Abbey.

Kloud Kart's analyst Adwoa has a Pandas script that answers "did the promotion work?". On the full two-year history it runs out of memory and is killed before it prints a line. This project replaces it with PySpark batch jobs that clean two years of raw exports into Iceberg tables Adwoa can query, and a table, `promo_performance`, with one row per promotion: its results, a fair comparison with ordinary weeks, and whether the comparison can be trusted.

## Deliverables

1. **Data diagnosis:** [`docs/data_findings.md`](docs/data_findings.md). 17 problems in the raw exports (findings 1 to 15 ranked by danger to the promotion decision; 16 and 17 found later and numbered after them), what looked wrong but isn't, and the row reconciliation. Evidence in [`work/notebooks/explore.ipynb`](work/notebooks/explore.ipynb).
2. **A working pipeline:** [`work/jobs/`](work/jobs). Seven stages run from one script, `run_pipeline.py`. Every raw row ends up either in a curated table or in `rejected_rows` with its reason.
3. **Decision notes:** [`docs/decisions/`](docs/decisions). Seven ADRs: sale time, pending revenue, baseline and reliability, partitioning, corrections, whether Spark is justified, and the reseller account.
4. **Measurement report:** [`docs/runtime_report.md`](docs/runtime_report.md). The Pandas baseline against Spark, timings against the targets, peak memory, and each tuning change with its before and after.
5. **Memo to Nana:** [`docs/memo_to_nana.md`](docs/memo_to_nana.md). One page, in her language.
6. **Improvement beyond the brief:** [`docs/improvement.md`](docs/improvement.md).

Operations: [`runbooks/recovery.md`](runbooks/recovery.md) tells whoever is on call how to start, check, stop and recover a run. [`postmortems/`](postmortems) holds four post-mortems: a full run killed for running out of memory in `load_events` (standing in for Drill 1, a job killed mid-write), a run stopped at closing time, Drill 2 (a rollback that went too far) and Drill 3 (the same month reprocessed twice).

## Folder layout

- `work/jobs/`: the pipeline. One file per stage, `run_pipeline.py` to run them in order, and shared code: `settings.py` (paths, table names, history period, the Spark session), `schemas.py` (every source's schema, the schema contract, and the values every stage shares, such as order statuses and reject reasons) and `tables.py` (the tables jobs append to or partly replace, the mid-lab changes to them, and how rejected rows are stored). Operations tools used by the runbook: `table_history.py` (a table's versions and layout), `rollback.py`, `remove_orphan_files.py`, `corrections_before_after.py` (the corrections' effect, by time travel), `compare_promo.py` (Drill 3) and `export_run_log.py`.
- `tests/`: unit tests, run with `pytest`; `.github/workflows/ci.yml` runs them and the style checks on every push.
- `work/notebooks/`: the exploration notebook behind the data findings.
- `docs/`: the written deliverables, with run evidence in `docs/evidence/`.
- `runbooks/` and `postmortems/`: as above.
- `ruff.toml`, `requirements.txt`, `requirements-dev.txt`, `.python-version`: style rules and exact versions.
- Not in the repo: the raw exports (Docker volume `kk-data`), the Iceberg warehouse (volume `kk-lake`), `.env`, and any CSV.

## The pipeline

1. `load_reference`: products and the promotion calendar.
2. `load_order_lines`: 25 monthly order exports; keeps the latest export of each order line.
3. `apply_corrections`: Finance's discount corrections, applied with a MERGE; each corrected line records Finance's reason.
4. `load_events`: both storefront platforms; one set of event names, prices in cedis, guests marked one way, repeated events removed.
5. `reconcile`: checks every table adds up and refers to things that exist. If it fails, no report is built.
6. `build_promo_performance`: the promotion table.
7. `maintain_tables`: combines small files and expires old table versions. Changes no rows.

Each stage's result goes to the `run_log` table as it finishes. A failed stage stops the run and exits with code 1; `--from-stage` restarts from it. Every stage replaces what it wrote before, so running it twice gives the same result: every complete full and one-month run since 18 December gave the same counts, each checked by `reconcile` (`docs/evidence/run_log_final.md`).

**Requirement changes during the lab**, both applied to the existing tables by `tables.evolve_tables`, which rewrites no data and leaves every earlier version readable:

- Finance: every corrected line says why. `order_lines` gained a `correction_reason` column (`ALTER TABLE ... ADD COLUMN`), filled by the corrections' MERGE (ADR-005).
- Adwoa: questions by day over the last 90 days. `events` moved from month to day partitions by partition evolution; months written before keep their old layout until a run rewrites them (ADR-004). `table_history.py events` lists the data files by the partitioning they were written with.

## Setup

Prerequisites: Docker Desktop with WSL2 (Windows) or Docker Engine with Compose v2, about 8 GB of free memory and 12 GB of free disk. The lab's `docker-compose.yml`, `spark-defaults.conf`, `generate_history.py` and `analyst_promo_report.py` come from the module resources and are kept unchanged.

1. Copy the settings file (PowerShell: `copy .env.example .env`; bash: `cp .env.example .env`), then set `COHORT` and a `JUPYTER_TOKEN` of your own. `.env` is never committed. Every result here comes from `COHORT=cohort_1`; another cohort gives different counts.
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
- Access while running: JupyterLab at `http://localhost:8888/lab?token=<your JUPYTER_TOKEN>`, the Spark UI at `http://localhost:4040`.
- Stop the environment: `docker compose down`. Never add `-v`: it deletes the generated data and every curated table.
- Checking a run, recovering from a failure and rolling a table back: [`runbooks/recovery.md`](runbooks/recovery.md).

Versions: Python and every library are pinned in `.python-version` and `requirements.txt`; Spark 4.1 and Iceberg runtime 1.11.0 (image `quay.io/jupyter/pyspark-notebook:2026-07-13`), catalog `lake` (Hadoop type). The Spark container is limited to 4 CPUs and 6 GB.

## Testing

- **Every run:** `reconcile` checks that every raw row is in a curated table or rejected with a reason, that keys are unique, and that every order line refers to a known product and promotion. If a check fails, the report is not built.
- **Unit tests:** `pip install -r requirements-dev.txt`, then `pytest` from the repository root (needs Java). They cover the rules that decide what is kept and how runs behave: export ranking, corrections, event cleaning, the reseller, one-month runs, the run lock and stage selection.
- **Style:** `ruff check .` and `ruff format --check .` (rules in `ruff.toml`).
- **A change:** run the pipeline on the 2% copy first (about 4 minutes), then on `history`.

## Results, full history

- 5,310,290 raw order lines: 5,089,479 curated, 220,811 rejected (November 2025 sent twice).
- 107,923,388 raw events: 107,493,310 curated, 430,078 rejected (429,495 repeated copies, 583 outside the history period).
- 1,891 corrections: 1,884 applied, 7 rejected (5 refunds for orders that don't exist, 2 copies).
- 74 promotions, 72 with enough data to judge; the 72 took GHS 225.4 million more than the same hours in ordinary weeks against GHS 56.5 million of discounts, with the reseller account set aside (ADR-007).
- Targets: rebuilding the curated history takes 15 min 23 s (target 20 minutes) and one month 2 min 15 s (target 3 minutes). A whole run, with the checks, the report and maintenance, takes 20 to 22 minutes, and 2 min 49 s to 3 min 7 s for one month (`docs/runtime_report.md`).

## Tested on

- **Timed runs:** the 18 December runs on commit `1b0f97a`, the 19 December set on `543cd18`, which added only `--to-stage`, the restart hint for reconcile and documents, so the stages ran the same code; run ids are in `docs/runtime_report.md`.
- **Final full-history runs:** commit `8443193`, full run `20261219T185113Z` (20 min 41 s) and one-month run `20261219T191158Z` (2 min 49 s). Every stage succeeded, reconcile passed, and the counts matched every earlier run. The four commits between `543cd18` and `8443193` changed documents, names and logging, and added tests; none changed a count.
- **Later commits** (19 December evening, up to `036d292`, the final code) move the reject reasons and rejected-row columns into `schemas.py` and `tables.py`, round event prices once, label skipped stages correctly, record a stop that run_log cannot take, and add tests. None changes a count. Each was checked with a full run on the dev copy, and `036d292` by dev run `20261219T213541Z`: every stage succeeded, with the same counts as every earlier dev run. The dev run-log rows of 19 December, including that run, are in [`docs/evidence/run_log_dev.md`](docs/evidence/run_log_dev.md). Two commit messages describe less or more than the commit holds: `8be6085` added only that file, in an earlier export, and its message describes the change made in `68f76eb`; `036d292` also names the 18 December commit in this README and in the runtime report, and `cd54928` adds that run to the log.
- The promotion figures are from `promo_performance` after run `20261219T143841Z`; the final runs rebuilt the same 74 rows. Every history run's stage times are in `docs/evidence/run_log_final.md`.
- Commit messages before 15 December, and `31d10de` on 15 December, do not use the `type: description` form; pushed history is not rewritten.

## Tables

All tables are in the Iceberg catalog `lake`, namespace `kloudkart`. An empty value in a curated table always means "does not apply", never "missing": rows missing a required value go to `rejected_rows` instead.

- **`order_lines`:** one row per order line (key: `order_id` + `line_no`), 5,089,479 rows, split by month of `order_ts`. Only `promo_code` and `correction_reason` can be empty: 4,764,182 lines were bought without a promotion, and only the 1,884 lines Finance corrected have a reason.
- **`events`:** one row per storefront event (key: `event_id`), 107,493,310 rows, split by day of `event_ts` (by month before the mid-lab change). Empty values: `customer_id` for guests (finding 8); `product_id` and `price_ghs` for searches only; `order_id` on every event that is not a purchase; `app_version` everywhere except the Android and iOS apps.
- **`products`:** one row per product (key: `product_id`), 1,200 rows.
- **`promotions`:** one row per promotion (key: `promo_code`), 74 rows.
- **`promo_performance`:** one row per promotion (key: `promo_code`), 74 rows. `orders` counts orders with a delivered or pending line; `revenue_ghs` counts delivered lines only (ADR-002). Both leave out the reseller account (ADR-007), shown apart in `reseller_orders` and `reseller_revenue_ghs`. `reliability_note` is empty for the 72 reliable promotions. `overlaps_with` lists promotions running in the same hours on the same products. FS2410A has no baseline: it started six days into the history, so it is marked unreliable.
- **`rejected_rows`:** one row per raw row left out, with `source`, `reason` and the original row as JSON, 650,896 rows. Each run replaces a source's rows; older versions expire with the snapshots after 30 days. The rows hold customer ids, so the table stays inside the lake and is never exported.
- **`applied_corrections`:** one row per correction applied (key: `order_id` + `line_no`), with the discount and reason it set; `reconcile` checks `order_lines` against it.
- **`run_log`:** one row per stage per run (key: `run_id` + `stage`), with its status, counts and, if it failed, a short error.