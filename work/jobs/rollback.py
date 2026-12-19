"""Roll a curated table back to one of its earlier versions (snapshots).

Only when no run is in progress, and only after checking what that snapshot holds
(runbooks/recovery.md, section 10). Without --confirm it only prints the snapshot the
table is on now and the one it would return to, and changes nothing. Afterwards, rerun
the pipeline from the stage after the one that wrote this table.

    spark-submit rollback.py order_lines <snapshot_id>                          # look only
    spark-submit rollback.py order_lines <snapshot_id> --confirm order_lines    # roll back

The confirmation is an argument, not a question at the prompt: under spark-submit the
Python process cannot read the keyboard.
"""

import argparse

import settings


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("table", choices=sorted(settings.CURATED_TABLES), help="the table, for example order_lines")
    parser.add_argument("snapshot_id", type=int, help="the snapshot to return to, from table_history.py")
    parser.add_argument("--confirm", metavar="TABLE", help="the table name again, to roll back for real")
    args = parser.parse_args()
    settings.acquire_run_lock(f"rollback of {args.table}")
    try:
        roll_back(args)
    finally:
        settings.release_run_lock()


def roll_back(args) -> None:
    """Print the current and target snapshots, and roll back only when confirmed."""
    spark = settings.get_spark("rollback")
    table = settings.CURATED_TABLES[args.table]
    current = spark.sql(
        f"SELECT snapshot_id FROM {table}.history WHERE is_current_ancestor ORDER BY made_current_at DESC"
    )
    now_on = current.first()["snapshot_id"]
    print(f"{table} is now on snapshot {now_on}; the rollback would return it to {args.snapshot_id}.")
    if args.confirm != args.table:
        print(f"Not confirmed, nothing changed. To roll back, run again with --confirm {args.table}.")
        spark.stop()
        return
    spark.sql(f"CALL {settings.CATALOG}.system.rollback_to_snapshot('{table}', {args.snapshot_id})").show(
        truncate=False
    )
    spark.stop()


if __name__ == "__main__":
    main()
