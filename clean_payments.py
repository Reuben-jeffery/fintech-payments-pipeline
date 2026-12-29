"""Clean one day of raw payments with Spark and flag suspicious customers."""
import os
import sys
from datetime import date

import boto3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:4566")
RAW = "s3a://fintech-payments-raw"
CLEAN = "s3a://fintech-payments-clean"
SCHEMA = ("payment_id string, customer_id string, amount_ngn long, "
          "channel string, status string, paid_at timestamp")

# Suspicious = 5 or more successful transfers of at least 500,000 naira in 10 minutes
LARGE_AMOUNT = 500_000
MIN_TRANSFERS = 5


def get_spark():
    return (
        SparkSession.builder.appName("clean-payments")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "Africa/Lagos")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4")
        .config("spark.hadoop.fs.s3a.endpoint", ENDPOINT)
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.access.key", "test")
        .config("spark.hadoop.fs.s3a.secret.key", "test")
        .getOrCreate()
    )


def create_clean_bucket():
    s3 = boto3.client("s3", endpoint_url=ENDPOINT, region_name="us-east-1",
                      aws_access_key_id="test", aws_secret_access_key="test")
    s3.create_bucket(Bucket=CLEAN.removeprefix("s3a://"))


def clean(raw):
    return raw.dropDuplicates(["payment_id"]).filter(F.col("customer_id").isNotNull())


def find_suspicious(payments):
    large = payments.filter(
        (F.col("channel") == "transfer")
        & (F.col("status") == "success")
        & (F.col("amount_ngn") >= LARGE_AMOUNT)
    )
    return (
        large.groupBy("customer_id", F.window("paid_at", "10 minutes", "1 minute"))
        .agg(F.count("*").alias("transfers"), F.sum("amount_ngn").alias("total_ngn"))
        .filter(F.col("transfers") >= MIN_TRANSFERS)
        .groupBy("customer_id")
        .agg(F.max("transfers").alias("transfers"), F.max("total_ngn").alias("total_ngn"))
        .orderBy("customer_id")
    )


def main():
    day = date.fromisoformat(sys.argv[1]) if len(sys.argv) > 1 else date.today()
    create_clean_bucket()
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")

    raw = spark.read.schema(SCHEMA).json(f"{RAW}/payments/payment_date={day}/payments.json").cache()
    payments = clean(raw).cache()
    suspicious = find_suspicious(payments)

    payments.coalesce(1).write.mode("overwrite").parquet(f"{CLEAN}/payments/payment_date={day}")
    suspicious.coalesce(1).write.mode("overwrite").parquet(f"{CLEAN}/suspicious/payment_date={day}")

    unique = raw.dropDuplicates(["payment_id"]).count()
    print(f"Raw rows:           {raw.count()}")
    print(f"Duplicates removed: {raw.count() - unique}")
    print(f"No customer ID:     {unique - payments.count()}")
    print(f"Clean rows:         {payments.count()}")
    print("Suspicious customers:")
    suspicious.show()
    spark.stop()


if __name__ == "__main__":
    main()