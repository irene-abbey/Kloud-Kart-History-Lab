# Kloud Kart history: two years of promotions, curated

Lab 05A, Data Engineering track, AmaliTech NSS (DE-NSP Group 3). Irene Djagbley Abbey.

Kloud Kart's analyst Adwoa has a Pandas script that answers "did the promotion work?". On the full two-year history it runs out of memory and is killed before it prints a line. This project replaces it with PySpark batch jobs that clean two years of raw exports into Iceberg tables Adwoa can query, and a table, `promo_performance`, with one row per promotion: its results, a fair comparison with ordinary weeks, and whether the comparison can be trusted.

## Deliverables

1. **Data diagnosis:** [`docs/data_findings.md`](docs/data_findings.md). 15 problems in the raw exports, ranked by danger to the promotion decision, what looked wrong but isn't, and the row reconciliation. Evidence in [`work/notebooks/explore.ipynb`](work/notebooks/explore.ipynb).
2. **A working pipeline:** [`work/jobs/`](work/jobs). Seven stages run from one script, `run_pipeline.py`. Every raw row ends up either in a curated table or in `rejected_rows` with its reason.
3. **Decision notes:** [`docs/decisions/`](docs/decisions). Six ADRs: sale time, pending revenue, baseline and reliability, partitioning, corrections, and whether Spark is justified.
4. **Measurement report:** [`docs/runtime_report.md`](docs/runtime_report.md). The Pandas baseline against Spark, full rebuild and one-month timings against the targets, peak memory, and each tuning change with its before and after.
5. **Memo to Nana:** [`docs/memo_to_nana.md`](docs/memo_to_nana.md). One page, in her language.
6. **Improvement beyond the brief:** [`docs/improvement.md`](docs/improvement.md).

Operations: [`docs/runbook.md`](docs/runbook.md) is for whoever is on call. It was written before the drills.

## Folder layout

- `work/jobs/`: the pipeline. Shared code: `settings.py` (paths, table names, history period, the Spark session), `schemas.py` (every source's schema and the schema contract), `tables.py` (every curated table's definition, and how rejected rows are stored). One file per stage, plus `run_pipeline.py` and the clean-up tool `remove_orphan_files.py`.
- `work/notebooks/`: the exploration notebook behind the data findings.
- `docs/`: everything written for people.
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

Each stage's result goes to the `run_log` table as it finishes. A failed stage stops the run, marks the later stages as not run, and exits with code 1; `--from-stage` restarts from it. Every stage replaces what it wrote before, so running it twice gives the same result.

## Running it

Requirements: Docker Desktop with WSL2 (Windows) or Docker Engine with Compose v2, about 8 GB of free memory and 12 GB of disk. The lab's `docker-compose.yml`, `spark-defaults.conf` and `generate_history.py` come from the module resources.

```
copy .env.example .env          # then set COHORT and JUPYTER_TOKEN
docker compose up -d
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'
docker compose exec spark bash
cd ~/work/jobs
spark-submit run_pipeline.py --dataset history
```

One month only: `spark-submit run_pipeline.py --dataset history --month 2025-11`. Checking a run, recovering from a failure and rolling a table back are in the runbook.

Versions: Spark 4.1 (image `quay.io/jupyter/pyspark-notebook:2026-07-13`), Iceberg runtime 1.11.0, catalog `lake` (Hadoop type). The Spark container is pinned to 4 CPUs and 6 GB.

## Results, full history

- 5,310,290 raw order lines: 5,089,479 curated, 220,811 rejected (November 2025 sent twice).
- 107,923,388 raw events: 107,493,310 curated, 430,078 rejected (429,495 repeated copies, 583 outside the history period).
- 1,891 corrections: 1,884 applied, 7 rejected (5 refunds for orders that don't exist, 2 copies).
- 74 promotions, 72 with enough data to judge.