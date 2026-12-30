"""Tests for the pipeline's rules. They run without Floci or Snowflake."""
from datetime import date, datetime

import pytest
from pyspark.sql import SparkSession

from check_quality import run_checks
from clean_payments import SCHEMA, clean, find_suspicious
from generate_payments import make_payments

DAY = date(2026, 12, 28)


@pytest.fixture(scope="session")
def spark():
    session = (SparkSession.builder.master("local[1]")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.sql.session.timeZone", "Africa/Lagos")
               .getOrCreate())
    yield session
    session.stop()


def to_frame(spark, payments):
    rows = [(p["payment_id"], p["customer_id"], p["amount_ngn"], p["channel"], p["status"], p["paid_at"])
            for p in payments]
    text_schema = SCHEMA.replace("paid_at timestamp", "paid_at string")
    return spark.createDataFrame(rows, text_schema).selectExpr(
        "payment_id", "customer_id", "amount_ngn", "channel", "status", "to_timestamp(paid_at) AS paid_at")


def transfers(count, amount=600_000, minutes_apart=1):
    return [{"payment_id": str(n), "customer_id": "C1", "amount_ngn": amount, "channel": "transfer",
             "status": "success", "paid_at": datetime(2026, 12, 28, 9, n * minutes_apart).isoformat()}
            for n in range(count)]


def test_same_day_gives_same_data():
    assert make_payments(DAY) == make_payments(DAY)


def test_clean_removes_duplicates_and_missing_customers(spark):
    raw = to_frame(spark, make_payments(DAY))
    assert raw.count() == 1030
    assert clean(raw).count() == 980


def test_five_large_transfers_are_suspicious(spark):
    found = find_suspicious(to_frame(spark, transfers(5))).collect()
    assert [(row.customer_id, row.transfers) for row in found] == [("C1", 5)]


@pytest.mark.parametrize("payments", [
    transfers(4),                      # too few
    transfers(5, amount=499_999),      # too small
    transfers(5, minutes_apart=10),    # too far apart
])
def test_normal_transfers_are_not_flagged(spark, payments):
    assert find_suspicious(to_frame(spark, payments)).count() == 0


def test_quality_checks_pass_on_clean_data(spark):
    payments = clean(to_frame(spark, make_payments(DAY)))
    assert all(passed for _, passed, _ in run_checks(payments, DAY))


def test_quality_checks_catch_raw_data(spark):
    results = run_checks(to_frame(spark, make_payments(DAY)), DAY)
    failed = {name for name, passed, _ in results if not passed}
    assert failed == {"No duplicate payments", "Customer ID present"}