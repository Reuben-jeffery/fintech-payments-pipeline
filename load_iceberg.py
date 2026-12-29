"""Load one day of clean payments into Iceberg tables in the Glue catalog."""
import os
import sys
from datetime import date

import boto3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:4566")
CLEAN = "s3a://fintech-payments-clean"
LAKE_BUCKET = "fintech-payments-lake"
ICEBERG = "1.9.1"

# Fake keys for Floci. Always set, so this script can never use real AWS keys.
os.environ.update(AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test", AWS_REGION="us-east-1")


def get_spark():
    settings = {
        "spark.driver.memory": "2g",
        "spark.sql.shuffle.partitions": "4",
        "spark.sql.session.timeZone": "Africa/Lagos",
        "spark.jars.packages": ",".join([
            "org.apache.hadoop:hadoop-aws:3.3.4",
            f"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:{ICEBERG}",
            f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG}",
        ]),
        # Reading the clean files
        "spark.hadoop.fs.s3a.endpoint": ENDPOINT,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.access.key": "test",
        "spark.hadoop.fs.s3a.secret.key": "test",
        # Iceberg tables, listed in the Glue catalog
        "spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lake.type": "rest",
        "spark.sql.catalog.lake.uri": f"{ENDPOINT}/iceberg",
        "spark.sql.catalog.lake.warehouse": "000000000000",
        "spark.sql.catalog.lake.rest.sigv4-enabled": "true",
        "spark.sql.catalog.lake.rest.signing-name": "glue",
        "spark.sql.catalog.lake.rest.signing-region": "us-east-1",
        "spark.sql.catalog.lake.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "spark.sql.catalog.lake.s3.endpoint": ENDPOINT,
        "spark.sql.catalog.lake.s3.path-style-access": "true",
        "spark.sql.catalog.lake.client.region": "us-east-1",
    }
    builder = SparkSession.builder.appName("load-iceberg").master("local[2]")
    for key, value in settings.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def create_tables(spark):
    s3 = boto3.client("s3", endpoint_url=ENDPOINT, region_name="us-east-1")
    s3.create_bucket(Bucket=LAKE_BUCKET)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.fintech LOCATION 's3://{LAKE_BUCKET}/fintech'")
    spark.sql("""
        CREATE TABLE IF NOT EXISTS lake.fintech.payments (
            payment_id string, customer_id string, amount_ngn bigint,
            channel string, status string, paid_at timestamp, payment_date date)
        USING iceberg PARTITIONED BY (payment_date)""")
    spark.sql("""
        CREATE TABLE IF NOT EXISTS lake.fintech.suspicious_customers (
            customer_id string, transfers bigint, total_ngn bigint, payment_date date)
        USING iceberg PARTITIONED BY (payment_date)""")


def load(spark, source, table, day):
    rows = (spark.read.parquet(f"{CLEAN}/{source}/payment_date={day}")
            .withColumn("payment_date", F.lit(day)))
    # Replace only this day, so running twice never creates duplicates
    rows.writeTo(f"lake.fintech.{table}").overwrite(F.col("payment_date") == F.lit(day))


def main():
    day = date.fromisoformat(sys.argv[1]) if len(sys.argv) > 1 else date.today()
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    create_tables(spark)
    load(spark, "payments", "payments", day)
    load(spark, "suspicious", "suspicious_customers", day)

    print("Rows per day:")
    spark.sql("""SELECT payment_date, count(*) AS payments
                 FROM lake.fintech.payments GROUP BY payment_date ORDER BY payment_date""").show()
    print("Suspicious customers:")
    spark.sql("SELECT * FROM lake.fintech.suspicious_customers ORDER BY payment_date, customer_id").show()
    spark.stop()


if __name__ == "__main__":
    main()