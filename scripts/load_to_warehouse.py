"""
load_to_warehouse.py — Stage 3: Silver Parquet -> warehouse raw table.

Locally the warehouse is Postgres (Snowflake stand-in). In production this becomes
a Snowflake external stage + COPY INTO, or Snowpipe for continuous loads.
The load pattern (truncate-and-load into a raw landing table, then let dbt do the
incremental modeling) is identical either way.
"""
import os

import boto3
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

S3_ENDPOINT = os.getenv("S3_ENDPOINT_URL", "http://localhost:4566")
BUCKET = os.getenv("LAKE_BUCKET", "crypto-lake")

PG = dict(
    host=os.getenv("WAREHOUSE_HOST", "localhost"),
    port=os.getenv("WAREHOUSE_PORT", "5433"),
    dbname=os.getenv("WAREHOUSE_DB", "analytics"),
    user=os.getenv("WAREHOUSE_USER", "dbt"),
    password=os.getenv("WAREHOUSE_PASSWORD", "dbt"),
)

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE TABLE IF NOT EXISTS raw.crypto_prices (
    coin_id        TEXT,
    symbol         TEXT,
    name           TEXT,
    current_price  NUMERIC(18,8),
    market_cap     BIGINT,
    volume_24h     BIGINT,
    pct_change_24h DOUBLE PRECISION,
    last_updated_ts TIMESTAMP,
    ingested_ts    TIMESTAMP,
    price_date     DATE
);
"""


def read_silver_parquet() -> pd.DataFrame:
    """Read all Silver Parquet part-files out of (Local)S3 into a DataFrame."""
    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT or None,
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
        region_name=os.getenv("AWS_REGION", "us-east-1"),
    )
    prefix = "silver/crypto_prices/"
    objs = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix).get("Contents", [])
    parts = [o["Key"] for o in objs if o["Key"].endswith(".parquet")]
    if not parts:
        raise RuntimeError("No Silver parquet files found — did the Spark job run?")

    frames = []
    for key in parts:
        obj = s3.get_object(Bucket=BUCKET, Key=key)
        frames.append(pd.read_parquet(__import__("io").BytesIO(obj["Body"].read())))
    return pd.concat(frames, ignore_index=True)


def main():
    df = read_silver_parquet()
    conn = psycopg2.connect(**PG)
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute(DDL)
            cur.execute("TRUNCATE raw.crypto_prices;")  # raw landing = full refresh
            cols = [
                "coin_id", "symbol", "name", "current_price", "market_cap",
                "volume_24h", "pct_change_24h", "last_updated_ts",
                "ingested_ts", "price_date",
            ]
            rows = list(df[cols].itertuples(index=False, name=None))
            execute_values(
                cur,
                f"INSERT INTO raw.crypto_prices ({', '.join(cols)}) VALUES %s",
                rows,
            )
        conn.commit()
        print(f"[load] loaded {len(df)} rows -> raw.crypto_prices")
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
