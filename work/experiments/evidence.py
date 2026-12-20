"""Write an experiment's result lines to its evidence file, as one block stamped with the run time.

Results are added to the end of the file, so the cases run one by one build one file. Each
block's first line names when it ran, so a rerun shows as a second dated block, never as a
silent copy of the first.
"""

from datetime import UTC, datetime


def add_block(path: str, lines: list) -> None:
    """Add lines to the end of path, the heading first, then the UTC time the block was written."""
    stamp = f"_run at {datetime.now(UTC):%Y-%m-%d %H:%M} UTC_"
    with open(path, "a", encoding="utf-8") as handle:
        handle.write("\n".join([lines[0], stamp, *lines[1:]]) + "\n\n")
