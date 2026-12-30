"""Check one day of clean payments. Any failed check stops the pipeline."""
import os
import sys
from datetime import date

from pyspark.sql import functions as F

from clean_payments import CLEAN, get_spark

MIN_ROWS = int(os.getenv("MIN_ROWS", "900"))
CHANNELS = ["transfer", "card", "ussd", "pos"]
STATUSES = ["success", "failed", "reversed"]


def run_checks(payments, day):
    """Return a list of (check name, passed, detail)."""
    def bad_rows(name, is_good):
        # A missing value counts as bad
        count = payments.filter(~F.coalesce(is_good, F.lit(False))).count()
        return name, count == 0, f"{count} bad rows"

    total = payments.count()
    duplicates = total - payments.select("payment_id").distinct().count()
    return [
        (f"At least {MIN_ROWS} rows", total >= MIN_ROWS, f"{total} rows"),
        ("No duplicate payments", duplicates == 0, f"{duplicates} duplicates"),
        bad_rows("Customer ID present", F.col("customer_id").isNotNull()),
        bad_rows("Amount above zero", F.col("amount_ngn") > 0),
        bad_rows("Known channel", F.col("channel").isin(CHANNELS)),
        bad_rows("Known status", F.col("status").isin(STATUSES)),
        bad_rows("Paid on the right day", F.to_date("paid_at") == F.lit(day)),
    ]


def main():
    day = date.fromisoformat(sys.argv[1]) if len(sys.argv) > 1 else date.today()
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    payments = spark.read.parquet(f"{CLEAN}/payments/payment_date={day}").cache()
    results = run_checks(payments, day)
    spark.stop()

    print(f"Data quality for {day}")
    for name, passed, detail in results:
        print(f"{'PASS' if passed else 'FAIL'}  {name:<24}{detail}")
    failed = [name for name, passed, _ in results if not passed]
    if failed:
        sys.exit(f"Stopping the pipeline. Failed: {', '.join(failed)}")
    print("All checks passed")


if __name__ == "__main__":
    main()