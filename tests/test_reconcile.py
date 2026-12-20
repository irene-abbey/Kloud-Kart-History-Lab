"""reconcile stops the run when the tables don't add up to the raw files."""

from decimal import Decimal

import pytest
import reconcile
import run_pipeline
import schemas
import settings

RUN = run_pipeline.RunContext("20261220T000000Z", "history", None)


@pytest.fixture
def small_lake(spark, tmp_path, monkeypatch):
    """Two order lines, one purchase event and nothing rejected, as temporary views."""
    orders = spark.createDataFrame(
        [("O1", 1, "P1", None, Decimal("0.00"), None, 100001), ("O2", 1, "P1", None, Decimal("0.00"), None, 7)],
        "order_id string, line_no int, product_id string, promo_code string, discount_ghs decimal(12,2), "
        "correction_reason string, customer_id bigint",
    )
    events = spark.createDataFrame(
        [("E1", schemas.EVENT_TYPE_NAMES["purchase"], "O1"), ("E2", schemas.EVENT_TYPE_NAMES["purchase"], "O2")],
        "event_id string, event_type string, order_id string",
    )
    views = {
        "ORDER_LINES_TABLE": orders,
        "EVENTS_TABLE": events,
        "PRODUCTS_TABLE": spark.createDataFrame([("P1",)], "product_id string"),
        "PROMOTIONS_TABLE": spark.createDataFrame([("FS1",)], "promo_code string"),
        "REJECTED_ROWS_TABLE": spark.createDataFrame([], "source string"),
        "APPLIED_CORRECTIONS_TABLE": spark.createDataFrame(
            [], "order_id string, line_no int, correct_discount_ghs decimal(12,2), correction_reason string"
        ),
    }
    for setting, frame in views.items():
        name = f"test_{setting.lower()}"
        frame.createOrReplaceTempView(name)
        monkeypatch.setattr(settings, setting, name)

    corrections = tmp_path / "corrections"
    corrections.mkdir()
    header = ",".join(name for name, _ in schemas.CORRECTION_COLUMNS)
    (corrections / "finance_corrections.csv").write_text(header + "\n")
    monkeypatch.setattr(settings, "source_path", lambda dataset: str(tmp_path))
    return monkeypatch


def raw_rows(orders, events):
    """Stand-in for the raw-file count: orders for the orders folder, events for the clickstream."""
    return lambda folder, versions: orders if folder.endswith("orders") else events


def test_balanced_tables_pass(spark, small_lake):
    small_lake.setattr(reconcile, "raw_parquet_rows", raw_rows(orders=2, events=2))
    counts = reconcile.run(spark, "history")
    assert counts["order_lines_plus_rejected"] == 2 and counts["events_plus_rejected"] == 2
    assert counts["reseller_order_lines"] == 1  # the reseller rule still matches its account


def test_a_raw_row_missing_from_both_tables_stops_reconcile(spark, small_lake):
    small_lake.setattr(reconcile, "raw_parquet_rows", raw_rows(orders=3, events=2))
    with pytest.raises(ValueError, match="order_lines_plus_rejected is 2, expected 3"):
        reconcile.run(spark, "history")


def test_a_failed_reconcile_ends_the_run_failed(spark, small_lake):
    small_lake.setattr(reconcile, "raw_parquet_rows", raw_rows(orders=3, events=2))
    logged = []
    small_lake.setattr(run_pipeline, "log_stage", lambda *args, **kwargs: logged.append((args[3], kwargs["status"])))
    small_lake.setattr(run_pipeline, "STAGES", [("reconcile", reconcile.run, "full")])
    small_lake.setattr(run_pipeline, "STAGE_NAMES", ["reconcile"])
    succeeded = run_pipeline.run_stages(spark, RUN, 0, 0)
    assert succeeded is False  # run_pipeline.py then exits with code 1
    assert logged == [("reconcile", "failed")]


def test_a_reseller_rule_that_matches_no_one_stops_reconcile(spark, small_lake, monkeypatch):
    small_lake.setattr(reconcile, "raw_parquet_rows", raw_rows(orders=2, events=2))
    monkeypatch.setattr(schemas, "RESELLER_CUSTOMER_IDS", [999])
    with pytest.raises(ValueError, match="reseller rule matches no one"):
        reconcile.run(spark, "history")
