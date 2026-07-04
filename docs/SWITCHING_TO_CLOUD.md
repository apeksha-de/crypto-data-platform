# Switching from Local to Real Cloud (AWS + Snowflake)

The whole point of this project's design: **local and cloud are the same architecture, different config.** When you're ready to run it on real infrastructure (e.g., to screenshot it for interviews or just to have done it), here's every change — all config, no rewrites.

## 1. S3 (replace LocalStack)

In `ingest/ingest.py`, `glue_jobs/bronze_to_silver.py`, `scripts/load_to_warehouse.py`:

- Set `S3_ENDPOINT_URL=""` (empty) so boto3/Spark talk to real AWS.
- Provide real credentials via an IAM user or, better, an **IAM role** (never hard-code keys).
- Create a real bucket: `aws s3 mb s3://your-crypto-lake`.

That's it — the `s3a://` paths and boto3 calls are identical.

## 2. Spark job (LocalStack Spark → AWS Glue or EMR)

The PySpark logic in `bronze_to_silver.py` runs unchanged. To run it as a **Glue job**:

- Upload the script to S3.
- Create a Glue job pointing at it (Glue 4.0 = Spark 3.3).
- Drop the local `.config("spark.hadoop.fs.s3a.*")` lines — Glue handles S3 auth via its IAM role.
- Add a **Glue Crawler** on the Silver prefix to populate the Glue Data Catalog, so Athena can query it.

## 3. Warehouse (Postgres → Snowflake)

Two changes:

**a) `scripts/load_to_warehouse.py`** — replace the Postgres insert with a Snowflake external stage + COPY:

```sql
CREATE STAGE crypto_stage URL='s3://your-crypto-lake/silver/crypto_prices/'
  CREDENTIALS=(AWS_ROLE='arn:aws:iam::...');
COPY INTO raw.crypto_prices FROM @crypto_stage FILE_FORMAT=(TYPE=PARQUET) MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE;
```

For continuous loads, use **Snowpipe** instead of manual COPY.

**b) `dbt_project/profiles.yml`** — swap the adapter:

```yaml
crypto_analytics:
  target: prod
  outputs:
    prod:
      type: snowflake
      account: "{{ env_var('SNOWFLAKE_ACCOUNT') }}"
      user: "{{ env_var('SNOWFLAKE_USER') }}"
      password: "{{ env_var('SNOWFLAKE_PASSWORD') }}"
      role: TRANSFORMER
      warehouse: TRANSFORMING
      database: ANALYTICS
      schema: dbt
      threads: 8
```

Install `dbt-snowflake` instead of `dbt-postgres`. **Every model, snapshot, and test file stays exactly the same** — that's the payoff of building on dbt.

## 4. Orchestration (local Airflow → MWAA)

Upload the `dags/` folder to your MWAA environment's S3 bucket. The DAG runs as-is; just point the connection env vars at the cloud services.

## Free-tier reality check

- **AWS Free Tier**: S3 (5GB), and Glue/EMR have small always-free or trial allowances — this dataset is tiny, so cost is near-zero if you tear resources down after.
- **Snowflake**: offers a **30-day free trial with $400 credit** — plenty to run this pipeline many times.

You don't need to spend money to prove these skills. Run it locally to *build* it, then optionally do one real cloud run to screenshot for your portfolio.
