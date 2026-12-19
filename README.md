# Kloud Kart history: two years of promotions, curated

Lab 05A, Data Engineering track, AmaliTech NSS (DE-NSP Group 3). Irene Djagbley Abbey.

Kloud Kart's analyst Adwoa has a Pandas script that answers "did the promotion work?". On the full two-year history it runs out of memory and is killed before it prints a line. This project replaces it with PySpark batch jobs that clean two years of raw exports into Iceberg tables Adwoa can query, and a table, `promo_performance`, with one row per promotion: its results, a fair comparison with ordinary weeks, and whether the comparison can be trusted.

## Deliverables

1. **Data diagnosis:** [`docs/data_findings.md`](docs/data_findings.md). 17 problems in the raw exports (findings 1 to 15 ranked by danger to the promotion decision; 16 and 17 found later and numbered after them), what looked wrong but isn't, and the row reconciliation. Evidence in [`work/notebooks/explore.ipynb`](work/notebooks/explore.ipynb).
2. **A working pipeline:** [`work/jobs/`](work/jobs). Seven stages run from one script, `run_pipeline.py`. Every raw row ends up either in a curated table or in `rejected_rows` with its reason.
3. **Decision notes:** [`docs/decisions/`](docs/decisions). Seven ADRs: sale time, pending revenue, baseline and reliability, partitioning, corrections, whether Spark is justified, and the reseller account.
4. **Measurement report:** [`docs/runtime_report.md`](docs/runtime_report.md). The Pandas baseline against Spark, full rebuild and one-month timings against the targets, peak memory, and each tuning change with its before and after. Rebuilding the curated history takes 15 min 23 s (target 20 minutes) and one month 2 min 15 s (target 3 minutes); a whole run with the checks and the report takes 20 to 22 minutes, and 2 min 49 s to 3 min 7 s for one month.
5. **Memo to Nana:** [`docs/memo_to_nana.md`](docs/memo_to_nana.md). One page, in her language.
6. **Improvement beyond the brief:** [`docs/improvement.md`](docs/improvement.md).
7. **Use of AI:** what was kept, fixed and rejected for each deliverable, at the end of this README (Use of AI).

Operations: [`runbooks/recovery.md`](runbooks/recovery.md) is for whoever is on call: how to start, check, stop and recover a run. It was written before the drills. Four post-mortems are in `postmortems/`: a real full run killed for running out of memory in the middle of `load_events`, which stands in for Drill 1 (a job killed mid-write); a run stopped at closing time; Drill 2 (a rollback that went too far); and Drill 3 (the same month reprocessed twice).

## Folder layout

- `work/jobs/`: the pipeline. Shared code: `settings.py` (paths, table names, history period, the Spark session), `schemas.py` (every source's schema, the schema contract, and the order statuses and event names every stage shares), `tables.py` (the definitions of the tables jobs append to or partly replace, and how rejected rows are stored). One file per stage, plus `run_pipeline.py` and the operations tools `remove_orphan_files.py`, `table_history.py`, `rollback.py` (used by the runbook), `compare_promo.py` (checks that a one-month run left `promo_performance` as the full run built it; Drill 3) and `export_run_log.py` (writes run log rows to a Markdown file, moved into `docs/evidence/` by hand because `docs/` is not mounted in the container).
- `tests/`: unit tests of the checks and rules that decide what is kept (run with `pytest`). `.github/workflows/ci.yml` runs the style checks and the tests on every push.
- `work/notebooks/`: the exploration notebook behind the data findings.
- `docs/`: the written deliverables: data findings, decision records (`docs/decisions/`), measurement report, memo and improvement.
- `runbooks/`: the recovery runbook for whoever is on call. `postmortems/`: one blameless post-mortem per drill.
- `ruff.toml`, `requirements.txt`, `requirements-dev.txt`, `.python-version`: the style rules and the exact versions used.
- Not in the repo: the raw exports (Docker volume `kk-data`), the Iceberg warehouse (volume `kk-lake`), `.env`, and any CSV.

## The pipeline

Stages, in the order `run_pipeline.py` runs them:

1. `load_reference`: products and the promotion calendar.
2. `load_order_lines`: 25 monthly order exports; keeps the latest export of each order line.
3. `apply_corrections`: Finance's discount corrections, applied with a MERGE.
4. `load_events`: both storefront platforms; one set of event names, prices in cedis, guests marked one way, repeated events removed.
5. `reconcile`: checks every table adds up and refers to things that exist. If it fails, no report is built.
6. `build_promo_performance`: the promotion table.
7. `maintain_tables`: combines small files and expires old table versions. Changes no rows.

Each stage's result goes to the `run_log` table as it finishes. A failed stage stops the run, marks the later stages as not run, and exits with code 1; `--from-stage` restarts from it. Every stage replaces what it wrote before, so running it twice gives the same result. This is recorded, not only claimed: four full-history runs and a one-month rerun produced identical counts, each checked by `reconcile` (`docs/runtime_report.md`, Results).

## Setup

Prerequisites: Docker Desktop with WSL2 (Windows) or Docker Engine with Compose v2, about 8 GB of free memory and 12 GB of free disk. To run the style check outside the container you also need Python (version in `.python-version`) and ruff (`pip install -r requirements-dev.txt`). The lab's `docker-compose.yml`, `spark-defaults.conf`, `generate_history.py` and `analyst_promo_report.py` come from the module resources and are kept unchanged.

1. Copy the settings file and fill it in (PowerShell: `copy`; bash: `cp`): `copy .env.example .env`, then set `COHORT` and a `JUPYTER_TOKEN` of your own. `.env` holds the token and is never committed. Every result in this repository comes from `COHORT=cohort_1`; another cohort gives different data and different counts.
2. Start the environment: `docker compose up -d`. Check with `docker compose ps`: `spark` must be running.
3. Generate the full history (20 to 40 minutes, once): `docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'`. For a small copy to practise on, add `--scale 0.02` and use `--out /home/jovyan/data/dev`.
4. Check the data before the first run: for `cohort_1` the generator's own summary reports 107,493,893 events; then the first full run's `reconcile` must report `raw_orders` 5,310,290 and `raw_events` 107,923,388. Any other count means a different cohort or an incomplete generation; regenerate before trusting a result.

## Running it

Before a whole-history run, shut down any notebook kernel and check that `docker compose exec spark pgrep -af "ipykernel|SparkSubmit"` lists nothing (a second Spark program can push the run over the 6 GB limit; `runbooks/recovery.md`, section 3).

```
docker compose exec spark bash
cd ~/work/jobs
spark-submit run_pipeline.py --dataset history
```

- One month only: `spark-submit run_pipeline.py --dataset history --month 2025-11`.
- The 2% practice copy, in its own tables (`lake.kloudkart_dev`): `KK_NAMESPACE=lake.kloudkart_dev spark-submit run_pipeline.py --dataset dev`.
- Restart from a failed stage: `spark-submit run_pipeline.py --dataset history --from-stage <stage>`.
- Rebuild the curated tables only (used to time the rebuild without the checks): `--to-stage load_events`, then `--from-stage reconcile`.
- Access while running: JupyterLab at `http://localhost:8888/lab?token=<your JUPYTER_TOKEN>`, the Spark UI at `http://localhost:4040`.
- Stop the environment: `docker compose down`. Never add `-v`: it deletes the generated data and every curated table.
- Checking a run, recovering from a failure and rolling a table back are in [`runbooks/recovery.md`](runbooks/recovery.md).

Versions: Python and every library are pinned in `.python-version` and `requirements.txt` (the exact environment of the image), Spark 4.1 and Iceberg runtime 1.11.0 (image `quay.io/jupyter/pyspark-notebook:2026-07-13`), catalog `lake` (Hadoop type). The Spark container is pinned to 4 CPUs and 6 GB.

## Testing

The pipeline tests itself on every run: the `reconcile` stage checks that every raw row is either in a curated table or rejected with a reason, that keys are unique, that every order line refers to a known product and promotion, and that no promotion line is left with a 0.00 discount. If any check fails, the run stops before the report is built. To test a change quickly, run the whole pipeline on the 2% copy (about 4 minutes, in its own namespace; see Running it), then on `history`.

Unit tests: `pip install -r requirements-dev.txt`, then `pytest` from the repository root. They check the rules that decide what is kept and how runs behave: the latest export of an order line decides even when it fails a check, which corrections are applied, how events from both platforms get the same names, prices and guest marking and which are rejected, which promotions overlap, that the reseller is kept out of the promotion measures, that a one-month run rebuilds only the promotions it can change and gives the same numbers as a full build, that a second run is refused while one holds the run lock and a plain kill still releases it, how `--from-stage` and `--to-stage` choose stages, and that the dev copy cannot write to the history tables. A local Spark session is started for them, so Java must be installed. The same checks run on every push (`.github/workflows/ci.yml`).

Code style: install the pinned version with `pip install -r requirements-dev.txt`, then run `ruff check .` and `ruff format --check .` from the repository root (rules in `ruff.toml`).

## Results, full history

- 5,310,290 raw order lines: 5,089,479 curated, 220,811 rejected (November 2025 sent twice).
- 107,923,388 raw events: 107,493,310 curated, 430,078 rejected (429,495 repeated copies, 583 outside the history period).
- 1,891 corrections: 1,884 applied, 7 rejected (5 refunds for orders that don't exist, 2 copies).
- 74 promotions, 72 with enough data to judge; the 72 reliable ones took GHS 225.4 million more than the same hours in ordinary weeks against GHS 56.5 million of discounts, with the reseller account set aside (ADR-007).
- Targets: rebuilding the curated history 15 min 23 s (under 20 minutes) and one month 2 min 15 s (under 3 minutes). A whole run, adding the reconcile check, the report and maintenance, takes 20 to 22 minutes, and 2 min 49 s to 3 min 7 s for one month (`docs/runtime_report.md`).

## Tested on

- **Final code: commit `8443193`** (19 December 2026). Runs on it: full run `20261219T185113Z` (20 min 41 s for the whole run; the four rebuild stages 932 s, about 15 min 50 s with start-up) and one-month run `20261219T191158Z` (2 min 49 s). Every stage succeeded and reconcile passed; the counts are the same as in every earlier run.
- **The timed runs in `docs/runtime_report.md`** ran on `543cd18`, before the last three code commits: full runs `20261219T114127Z`, `20261219T120130Z`, `20261219T122300Z` and `20261219T124507Z`; one-month runs `20261219T130627Z` and `20261219T130935Z`; the timed rebuild `20261219T141547Z` with its checks `20261219T143114Z`, and the timed month rebuild `20261219T143628Z` with its checks `20261219T143841Z`.
- **Commits after `543cd18`:** `84d4500` changed documents and moved `compare_promo.py` into `work/jobs`; `08ca461` renamed variables and gave `compare_promo.py` a `main()`; `4b22eeb` moved shared names into `schemas.py` and `settings.py`, released the lock on SIGTERM, added the rollback confirmation and `export_run_log.py`, and corrected documents; `8443193` logs a kill in run_log, adds tests for the repeat ranking and the lock, and accounts for every run in the documents. None changed a count, as the final runs show; the one change in output is that a month run logs `promotions_rebuilt` instead of `promotions`.
- The run-log rows of every history run since 18 December are in `docs/evidence/run_log_final.md`.
- The promotion figures in this README and in `docs/` are from `promo_performance` after run `20261219T143841Z`, and the final runs rebuilt the same 74 rows.

## Submission check

Checked with a repository linter built from AmaliTech's sloppiness reviews (`de-submission-gate`, run on a fresh clone with `--lab de05`). Every failure was fixed except these, each kept on purpose:

- **Image tags flagged in `docker-compose.yml`:** the compose file is the lab's own, kept unchanged so measurements are comparable; the flagged lines refer to one pinned image tag through a YAML alias. No healthchecks are added for the same reason.
- **The word pending flagged as a stale status:** here it is an order status in the data, not an unfinished task.
- **Notebook outputs kept:** `docs/data_findings.md` cites them as evidence, so they stay exactly as run.
- **Commit messages that do not use the `type: description` form:** the commits before 15 December, and `31d10de` (fixes) on 15 December, which set the ruff target to Python 3.13 and removed the Use of AI section by mistake; the section is restored. History is already pushed and is not rewritten; every other commit from 15 December uses the form.
- **Bundle files (`generate_history.py`, `analyst_promo_report.py`):** the lab's own, kept unchanged and excluded from the style rules in `ruff.toml`.
- **Warnings judged acceptable:** `combined` in `load_events.py` and `rows` in `load_order_lines.py` are each one table built up step by step, so the name keeps one meaning; the safe-to-rerun claims are backed by the reruns in `docs/runtime_report.md`; the container limits match the brief (Spark 4 CPUs, 6 GB); the status values also appear in the lab's data generator, which is not part of the pipeline; the runbook's section references are not legal text.

## Tables

All tables are in the Iceberg catalog `lake`, namespace `kloudkart`. Counts are from the full-history runs of 19 December 2026 (Tested on). An empty value in a curated table always means "does not apply", never "missing": rows with missing required values are moved to `rejected_rows` instead.

- **`order_lines`:** one row per order line (key: `order_id` + `line_no`), 5,089,479 rows, split by month of `order_ts`. Only `promo_code` can be empty: 4,764,182 lines were bought without a promotion; 325,297 used one.
- **`events`:** one row per storefront event (key: `event_id`), 107,493,310 rows, split by month of `event_ts`. Empty values:
  - `customer_id`: guests, 33,639,479 events (both platforms now mark guests the same way; finding 8).
  - `product_id` and `price_ghs`: search events, which have no product (all 6,724,478 searches, and nothing else).
  - `order_id`: every event that is not a purchase. All 5,089,479 purchases have one, which matches the 5,089,479 order lines.
  - `app_version`: only the Android and iOS apps record it. It is empty on every old-platform event (35,338,131) and on the new platform's desktop and mobile web events (32,641,518).
- **`products`:** one row per product (key: `product_id`), 1,200 rows.
- **`promotions`:** one row per promotion (key: `promo_code`), 74 rows.
- **`promo_performance`:** one row per promotion (key: `promo_code`), 74 rows. `orders` counts orders with a delivered or pending line, while `revenue_ghs` counts delivered lines only (ADR-002). Both leave out the reseller account (customer 100001), whose orders and delivered revenue in each promotion's hours are in `reseller_orders` and `reseller_revenue_ghs` (ADR-007). `reliability_note` is empty for the 72 reliable promotions. `overlaps_with` lists other promotions running in the same hours on the same products, whose results share those orders. FS2410A has no baseline and no lift: it started on 7 October 2024, six days into the history, so there are no earlier weeks to compare it with, and it is marked unreliable.
- **`rejected_rows`:** one row per raw row left out of a curated table, with `source`, the `reason` and the original row as JSON, 650,896 rows (220,811 order lines, 430,078 events, 7 corrections).
- **`applied_corrections`:** one row per correction applied by `apply_corrections` (key: `order_id` + `line_no`), with the discount it set; `reconcile` checks the corrections against this list.
- **`run_log`:** one row per stage per run (key: `run_id` + `stage`), with its status, counts and, if it failed, a short error.