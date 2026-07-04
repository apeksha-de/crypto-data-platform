"""
ingest.py — Stage 1: CoinGecko API -> Bronze layer (raw JSON on S3).

Design notes (interview-relevant):
- Idempotent: each run writes to a date/timestamp-partitioned key, so re-runs
  never corrupt existing data (Bronze is immutable and replayable).
- Event-time watermark: we stamp `ingested_at` so downstream layers can do
  event-time processing and late-data handling.
- Fails loud: any API/network error raises, so the Airflow task fails and retries
  rather than silently writing empty data.
"""
import io
import json
import os
from datetime import datetime, timezone

import boto3
import requests

# --- Config (env-overridable so the same code runs local or in cloud) ---
S3_ENDPOINT = os.getenv("S3_ENDPOINT_URL", "http://localhost:4566")  # LocalStack
BUCKET = os.getenv("LAKE_BUCKET", "crypto-lake")
API_URL = "https://api.coingecko.com/api/v3/coins/markets"
COINS = ["bitcoin", "ethereum", "solana", "cardano", "polkadot", "chainlink"]


def get_s3_client():
    """boto3 S3 client. Points at LocalStack locally; drop S3_ENDPOINT_URL in prod."""
    kwargs = {
        "aws_access_key_id": os.getenv("AWS_ACCESS_KEY_ID", "test"),
        "aws_secret_access_key": os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
        "region_name": os.getenv("AWS_REGION", "us-east-1"),
    }
    if S3_ENDPOINT:  # empty in real AWS
        kwargs["endpoint_url"] = S3_ENDPOINT
    return boto3.client("s3", **kwargs)


def fetch_market_data():
    """Pull current market data for our coin universe. Raises on failure."""
    params = {
        "vs_currency": "usd",
        "ids": ",".join(COINS),
        "order": "market_cap_desc",
        "per_page": len(COINS),
        "page": 1,
        "price_change_percentage": "24h",
    }
    resp = requests.get(API_URL, params=params, timeout=30)
    resp.raise_for_status()
    data = resp.json()
    if not isinstance(data, list) or not data:
        raise ValueError("API returned no market data")
    return data


def main():
    ingested_at = datetime.now(timezone.utc).isoformat()
    dt = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    records = fetch_market_data()
    # Attach the event-time watermark to every record.
    for r in records:
        r["ingested_at"] = ingested_at

    body = "\n".join(json.dumps(r) for r in records)  # newline-delimited JSON
    # Partitioned, timestamped key -> idempotent, prunable, replayable.
    key = f"bronze/crypto_prices/dt={dt}/{ts}.json"

    s3 = get_s3_client()
    s3.put_object(Bucket=BUCKET, Key=key, Body=body.encode("utf-8"))
    print(f"[ingest] wrote {len(records)} records -> s3://{BUCKET}/{key}")


if __name__ == "__main__":
    main()
