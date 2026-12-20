"""Rehearse the brief's second drill: a new export, dropped beside the others, with a changed column.

Copies the 2% dev copy's order exports into a scratch folder (the raw exports are never
touched), adds one new export made from the last one with a column changed, and runs
the pipeline's own read of the order exports on that folder. The pipeline must stop
loudly before reading any rows. Two changes are tried, one at a time: a renamed column
and a column whose type changed.

Run inside the container from ~/work/experiments:
    spark-submit drill2_changed_column.py
Writes only under /home/jovyan/lake/drill2, deleted at the end; results are appended
to /home/jovyan/work/drill2_rehearsal.md.
"""

import argparse
import glob
import os
import shutil
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))

import evidence
import load_order_lines
import pyarrow as pa
import pyarrow.parquet as pq
import schemas
import settings

SCRATCH = "/home/jovyan/lake/drill2"
NEW_EXPORT = "export_date=2026-11-02"  # the dev copy's last real export is 2026-10-02


def renamed(table: pa.Table) -> pa.Table:
    return table.rename_columns(["discount_amount_ghs" if n == "discount_ghs" else n for n in table.column_names])


def retyped(table: pa.Table) -> pa.Table:
    index = table.column_names.index("quantity")
    return table.set_column(index, "quantity", table.column("quantity").cast(pa.string()))


CHANGES = {"discount_ghs renamed to discount_amount_ghs": renamed, "quantity stored as text": retyped}


def main() -> None:
    parser = argparse.ArgumentParser(description="Rehearse Drill 2 on a scratch copy of the dev exports.")
    parser.add_argument("--out", default="/home/jovyan/work/drill2_rehearsal.md")
    args = parser.parse_args()
    source = f"{settings.DATA_ROOT}/dev/orders"
    last_export = max(glob.glob(f"{source}/export_date=*"))
    with settings.spark_session("drill2_rehearsal") as spark:
        lines = ["### Drill 2 rehearsal: a changed column in a new order export"]
        for label, change in CHANGES.items():
            shutil.rmtree(SCRATCH, ignore_errors=True)
            shutil.copytree(source, f"{SCRATCH}/orders")
            os.makedirs(f"{SCRATCH}/orders/{NEW_EXPORT}")
            changed = change(
                pq.ParquetFile(min(glob.glob(f"{last_export}/*.parquet"))).read()
            )  # the file alone, no folder columns
            pq.write_table(changed, f"{SCRATCH}/orders/{NEW_EXPORT}/part-00000.parquet")
            try:
                load_order_lines.build(spark, SCRATCH)
                lines.append(f"- {label}: NOT CAUGHT. The pipeline read the new export without stopping.")
            except schemas.SchemaContractError as error:
                message = str(error).replace(SCRATCH, "<scratch copy>")
                lines.append(f"- {label}: stopped before reading any row. Message: {message}")
            print(lines[-1], flush=True)
        shutil.rmtree(SCRATCH, ignore_errors=True)
        evidence.add_block(args.out, lines)


if __name__ == "__main__":
    main()
