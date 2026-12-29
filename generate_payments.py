"""Create one day of fake payments and upload them to S3 (Floci by default)."""
import json
import os
import random
import sys
from datetime import date, datetime, timedelta

import boto3

BUCKET = "fintech-payments-raw"
ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:4566")
CHANNELS = ["transfer", "card", "ussd", "pos"]
STATUSES = ["success"] * 8 + ["failed", "reversed"]


def make_payments(day, count=1000):
    rng = random.Random(day.isoformat())  # same day always gives the same data
    midnight = datetime(day.year, day.month, day.day)
    payments = []

    def add(customer, amount, channel, status, paid_at):
        payments.append({
            "payment_id": f"{day:%Y%m%d}-{len(payments) + 1:05d}",
            "customer_id": customer,
            "amount_ngn": amount,
            "channel": channel,
            "status": status,
            "paid_at": paid_at.isoformat(),
        })

    # Normal payments
    for _ in range(count - 15):
        add(f"C{rng.randint(1, 300):04d}", rng.randint(1, 500) * 100, rng.choice(CHANNELS),
            rng.choice(STATUSES), midnight + timedelta(seconds=rng.randrange(86400)))

    # Suspicious: 3 customers each send 5 large transfers within 5 minutes
    for customer in rng.sample(range(1, 301), 3):
        start = midnight + timedelta(seconds=rng.randrange(80000))
        for minute in range(5):
            add(f"C{customer:04d}", rng.randint(500, 900) * 1000, "transfer",
                "success", start + timedelta(minutes=minute))

    # Bad data on purpose, for the cleaning step to catch
    for payment in rng.sample(payments[:count - 15], 20):
        payment["customer_id"] = None
    payments += [dict(p) for p in rng.sample(payments, 30)]
    return payments


def main():
    day = date.fromisoformat(sys.argv[1]) if len(sys.argv) > 1 else date.today()
    payments = make_payments(day)
    s3 = boto3.client("s3", endpoint_url=ENDPOINT, region_name="us-east-1",
                      aws_access_key_id="test", aws_secret_access_key="test")
    s3.create_bucket(Bucket=BUCKET)
    key = f"payments/payment_date={day}/payments.json"
    s3.put_object(Bucket=BUCKET, Key=key, Body="\n".join(json.dumps(p) for p in payments).encode())
    print(f"Uploaded {len(payments)} payments to s3://{BUCKET}/{key}")


if __name__ == "__main__":
    main()