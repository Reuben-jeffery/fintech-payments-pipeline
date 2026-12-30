"""Load one day of checked payments from S3 into Snowflake."""
import io
import os
import sys
import tempfile
from datetime import date
from pathlib import Path

import boto3
import pandas as pd
import snowflake.connector

ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:4566")
BUCKET = "fintech-payments-clean"

# Snowflake table -> (folder in the clean bucket, columns)
TABLES = {
    "PAYMENTS": ("payments", {
        "payment_id": "STRING", "customer_id": "STRING", "amount_ngn": "NUMBER(18,0)",
        "channel": "STRING", "status": "STRING", "paid_at": "TIMESTAMP_TZ", "payment_date": "DATE"}),
    "SUSPICIOUS_CUSTOMERS": ("suspicious", {
        "customer_id": "STRING", "transfers": "NUMBER(9,0)", "total_ngn": "NUMBER(18,0)",
        "payment_date": "DATE"}),
}


def read_clean(folder, day):
    s3 = boto3.client("s3", endpoint_url=ENDPOINT, region_name="us-east-1",
                      aws_access_key_id="test", aws_secret_access_key="test")
    files = s3.list_objects_v2(Bucket=BUCKET, Prefix=f"{folder}/payment_date={day}/").get("Contents", [])
    parts = [pd.read_parquet(io.BytesIO(s3.get_object(Bucket=BUCKET, Key=f["Key"])["Body"].read()))
             for f in files if f["Key"].endswith(".parquet")]
    if not parts:
        sys.exit(f"No clean files for {folder} on {day}. Run clean_payments.py first.")
    rows = pd.concat(parts, ignore_index=True)
    rows["payment_date"] = day.isoformat()
    if "paid_at" in rows:
        lagos = pd.to_datetime(rows["paid_at"], utc=True).dt.tz_convert("Africa/Lagos")
        rows["paid_at"] = lagos.map(lambda t: t.isoformat(sep=" "))
    return rows


def load(cursor, table, columns, rows, day):
    names = ", ".join(columns)
    types = ", ".join(f"{name} {kind}" for name, kind in columns.items())
    cursor.execute(f"CREATE TABLE IF NOT EXISTS {table} ({types})")
    cursor.execute(f"CREATE OR REPLACE TEMPORARY STAGE LOAD_{table}")
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / f"{table.lower()}.csv"
        rows[list(columns)].to_csv(path, index=False)
        cursor.execute(f"PUT file://{path} @LOAD_{table}")

    # Replace only this day. If the copy fails, the old rows stay in place
    cursor.execute("BEGIN")
    try:
        cursor.execute(f"DELETE FROM {table} WHERE payment_date = %s", (day.isoformat(),))
        cursor.execute(f"COPY INTO {table} ({names}) FROM @LOAD_{table} "
                       "FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1) FORCE = TRUE")
        cursor.execute("COMMIT")
    except Exception:
        cursor.execute("ROLLBACK")
        raise


def main():
    day = date.fromisoformat(sys.argv[1]) if len(sys.argv) > 1 else date.today()
    data = {table: read_clean(folder, day) for table, (folder, _) in TABLES.items()}
    with snowflake.connector.connect(connection_name="payments") as connection:
        cursor = connection.cursor()
        for table, (_, columns) in TABLES.items():
            load(cursor, table, columns, data[table], day)
            cursor.execute(f"SELECT COUNT(*) FROM {table} WHERE payment_date = %s", (day.isoformat(),))
            print(f"{table:<22}{cursor.fetchone()[0]} rows for {day}")


if __name__ == "__main__":
    main()