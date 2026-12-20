"""Summarise promo_performance per category: the figures the memo quotes, from the table itself.

For the promotions with a reliable result (reliable = true), per category: how many sales,
how many times the usual orders they took (orders against the baseline week's orders:
the lowest, the median and the highest), the extra delivered takings after discounts
(revenue_ghs less baseline_revenue_ghs) and the discounts given (discount_ghs). Then the
same over every reliable promotion, and each unreliable one with its reason.

Run inside the container from ~/work/jobs, after a full run:
    spark-submit promo_summary.py --out /home/jovyan/work/promo_summary.md
docs/ is not mounted in the container, so the file is then moved to docs/evidence/.
Reads only; writes nothing but the summary file.
"""

import argparse
from datetime import UTC, datetime

import settings
from pyspark.sql import functions as F

MILLION = 1_000_000


def times_usual() -> F.Column:
    """Orders in the promotion's hours as a multiple of an average baseline week's orders."""
    return F.col("orders") / F.col("baseline_orders")


def baseline_text(baseline_orders) -> str:
    """An average baseline week's orders in words, or that there is no baseline."""
    return "no baseline week" if baseline_orders is None else f"{baseline_orders} in an average baseline week"


def summary_lines(performance) -> list:
    """The summary as markdown lines, one per category, then the totals and the unreliable promotions."""
    reliable = performance.filter(F.col("reliable"))
    measures = [
        F.count("*").alias("sales"),
        F.min(times_usual()).alias("fewest"),
        F.median(times_usual()).alias("median"),  # exact: the middle value, or the mean of the two middle ones
        F.max(times_usual()).alias("most"),
        F.sum(F.col("revenue_ghs") - F.col("baseline_revenue_ghs")).alias("extra"),
        F.sum("discount_ghs").alias("discount"),
        F.min("lift_orders").alias("lowest_lift"),
    ]
    lines = [
        "## Promotions per category (reliable results only)",
        "",
        (
            "Times the usual orders: the promotion's orders against an average baseline week's, lowest, median "
            "and highest. Extra takings: delivered revenue after discounts less the baseline's. Millions of cedis."
        ),
        "",
    ]
    for row in reliable.groupBy("category").agg(*measures).orderBy(F.desc("extra")).collect():
        lines.append(
            f"- **{row['category']}:** {row['sales']} sales; {row['fewest']:.1f} / {row['median']:.1f} / "
            f"{row['most']:.1f} times the usual orders; {float(row['extra']) / MILLION:.1f} extra for "
            f"{float(row['discount']) / MILLION:.1f} of discount; lowest order lift {row['lowest_lift']:.4f}"
        )
    total = reliable.agg(*measures).first()
    lines += [
        "",
        (
            f"- **All {total['sales']} reliable promotions:** {total['fewest']:.1f} to {total['most']:.1f} times "
            f"the usual orders (median {total['median']:.1f}); {float(total['extra']) / MILLION:.1f} extra for "
            f"{float(total['discount']) / MILLION:.1f} of discount, "
            f"{float(total['extra']) / float(total['discount']):.2f} of extra takings per cedi of discount; "
            f"lowest order lift {total['lowest_lift']:.4f}"
        ),
        "",
        "## Unreliable results",
        "",
    ]
    for row in performance.filter(~F.col("reliable")).orderBy("starts_at").collect():
        lines.append(
            f"- **{row['promo_code']}** ({row['category']}): {row['orders']} orders against "
            f"{baseline_text(row['baseline_orders'])}; {row['reliability_note']}"
        )
    return lines


def main() -> None:
    parser = argparse.ArgumentParser(description="Summarise promo_performance per category.")
    parser.add_argument("--out", default="/home/jovyan/work/promo_summary.md", help="where to write the summary")
    args = parser.parse_args()
    with settings.spark_session("promo_summary") as spark:
        lines = summary_lines(spark.table(settings.PROMO_PERFORMANCE_TABLE))
        snapshot = spark.sql(
            f"SELECT snapshot_id FROM {settings.PROMO_PERFORMANCE_TABLE}.snapshots ORDER BY committed_at DESC LIMIT 1"
        ).first()["snapshot_id"]
    written = datetime.now(UTC).strftime("%Y-%m-%d %H:%M")
    lines = [f"_Written {written} UTC from `{settings.PROMO_PERFORMANCE_TABLE}` at snapshot {snapshot}._", "", *lines]
    with open(args.out, "w", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
