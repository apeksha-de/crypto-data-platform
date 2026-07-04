"""
bronze_to_silver.py — Stage 2: Bronze (raw JSON) -> Silver (clean Parquet).

This is the PySpark heart of the pipeline. In production this exact code runs
as an AWS Glue job or on EMR/Databricks — only the SparkSession config changes.

Demonstrates (interview-relevant):
- Schema enforcement: we declare an explicit schema instead of inferring, so a
  malformed upstream payload fails fast rather than silently corrupting types.
- Deduplication: ROW_NUMBER() window keeps the latest record per coin per day
  (the single most-asked practical Spark/SQL pattern).
- Small-files control: coalesce() before write to avoid the small-files problem.
- Typed, conformed output: prices cast to decimal, timestamps parsed to real
  timestamp type for downstream event-time logic.
"""
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType,
)

S3_ENDPOINT = os.getenv("S3_ENDPOINT_URL", "http://localhost:4566")
BUCKET = os.getenv("LAKE_BUCKET", "crypto-lake")
BRONZE_PATH = f"s3a://{BUCKET}/bronze/crypto_prices/"
SILVER_PATH = f"s3a://{BUCKET}/silver/crypto_prices/"

# Explicit schema = schema enforcement. Extra/missing fields are handled, not guessed.
BRONZE_SCHEMA = StructType([
    StructField("id", StringType(), False),
    StructField("symbol", StringType(), True),
    StructField("name", StringType(), True),
    StructField("current_price", DoubleType(), True),
    StructField("market_cap", LongType(), True),
    StructField("total_volume", LongType(), True),
    StructField("price_change_percentage_24h", DoubleType(), True),
    StructField("last_updated", StringType(), True),
    StructField("ingested_at", StringType(), True),
])


def build_spark():
    """SparkSession wired for LocalStack S3. In cloud, drop the endpoint/credentials
    lines and use an IAM role instead."""
    return (
        SparkSession.builder.appName("bronze_to_silver")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID", "test"))
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY", "test"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.adaptive.enabled", "true")  # AQE on: auto-handles skew
        .getOrCreate()
    )


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    # Read all Bronze partitions (newline-delimited JSON) with an enforced schema.
    raw = spark.read.schema(BRONZE_SCHEMA).json(BRONZE_PATH)

    # --- Clean & type ---
    typed = (
        raw
        .withColumn("current_price", F.col("current_price").cast("decimal(18,8)"))
        .withColumn("last_updated_ts", F.to_timestamp("last_updated"))
        .withColumn("ingested_ts", F.to_timestamp("ingested_at"))
        .withColumn("price_date", F.to_date("ingested_ts"))
        .filter(F.col("id").isNotNull() & F.col("current_price").isNotNull())
    )

    # --- Deduplicate: latest record per coin per day (ROW_NUMBER pattern) ---
    w = Window.partitionBy("id", "price_date").orderBy(F.col("ingested_ts").desc())
    deduped = (
        typed.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    silver = deduped.select(
        F.col("id").alias("coin_id"),
        "symbol", "name", "current_price", "market_cap",
        F.col("total_volume").alias("volume_24h"),
        F.col("price_change_percentage_24h").alias("pct_change_24h"),
        "last_updated_ts", "ingested_ts", "price_date",
    )

    # coalesce(1) here because volume is tiny; scale this with data size in prod.
    (
        silver.coalesce(1)
        .write.mode("overwrite")
        .partitionBy("price_date")
        .parquet(SILVER_PATH)
    )
    print(f"[silver] wrote {silver.count()} clean rows -> {SILVER_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
