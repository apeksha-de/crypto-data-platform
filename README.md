# Crypto Analytics Data Platform — End-to-End Modern Data Stack

A production-style, end-to-end data pipeline that ingests live cryptocurrency market data and turns it into analytics-ready models. Built on the modern data stack — **S3 → Spark → Snowflake → dbt**, orchestrated by **Airflow** — and designed to run **fully locally** (no cloud account or credit card required) using LocalStack (AWS emulator) and PostgreSQL (Snowflake stand-in), with clear notes on switching to real cloud services.

> Built by Apeksha Srivastav · Data Engineer · [github.com/apeksha-de](https://github.com/apeksha-de)

---

## Why this project

Most data-engineering portfolios are notebook demos. This one demonstrates the things hiring teams at product companies actually probe for:

- **Medallion architecture** (Bronze → Silver → Gold) on object storage
- **Spark ETL** with schema enforcement and deduplication
- **ELT with dbt** — staging/mart models, an **incremental** model, an **SCD2 snapshot**, and **data-quality tests**
- **Orchestration** with Airflow (a real DAG with dependencies, retries, and sensors)
- **Data quality gates** between layers (row-count reconciliation, null/uniqueness tests)
- **Cloud-agnostic design** — the exact same architecture maps 1:1 to a production AWS + Snowflake stack

---

## Architecture

![Architecture](docs/architecture.png)

```
                                    ┌──────────────────────────────────────────────────────┐
                                    │                    AIRFLOW (orchestration)             │
                                    │   ingest → bronze→silver (Spark) → load → dbt → tests  │
                                    └──────────────────────────────────────────────────────┘
                                                          │ triggers each stage
                                                          ▼
  ┌─────────────┐     ┌──────────────────── S3 (LocalStack) ────────────────────┐     ┌───────────────────┐
  │  CoinGecko  │     │  BRONZE            SILVER              (Parquet)         │     │   SNOWFLAKE        │
  │  public API │───▶ │  raw JSON     ──▶  cleaned, deduped,  ──────────────────┼───▶ │   (Postgres local) │
  │  (no key)   │     │  (immutable)       typed, watermarked                   │     │   GOLD via dbt     │
  └─────────────┘     └────────────────────────────────────────────────────────┘     └───────────────────┘
        ingest.py            Spark job: bronze_to_silver.py                              stg → marts + snapshot
                                                                                         + dbt tests (DQ gate)
```

**Data flow, layer by layer:**

| Layer | Where | What happens | Tool |
|---|---|---|---|
| Ingest | `ingest/ingest.py` | Pull live prices from CoinGecko, write raw JSON | Python + requests |
| Bronze | `s3://crypto-lake/bronze/` | Raw JSON stored immutably, partitioned by date | S3 (LocalStack) |
| Silver | `s3://crypto-lake/silver/` | Cleaned, typed, deduplicated Parquet | PySpark |
| Load | Snowflake `raw.crypto_prices` | Silver Parquet loaded into the warehouse | COPY / Python loader |
| Gold | dbt `marts.*` | Staging → dimensional marts, incremental fact, SCD2 snapshot | dbt |
| Quality | throughout | Row-count reconciliation + dbt tests | Python + dbt |

---

## Tech stack

| Concern | Local (this repo) | Production equivalent |
|---|---|---|
| Object storage | **LocalStack S3** | AWS S3 |
| Spark ETL | **Local PySpark** | AWS Glue / EMR / Databricks |
| Warehouse | **PostgreSQL** | **Snowflake** |
| Transformation | **dbt-postgres** | **dbt-snowflake** |
| Orchestration | **Airflow (Docker)** | Airflow / MWAA |
| Containerization | **Docker Compose** | ECS / Kubernetes |

Switching to real cloud is a config change, not a rewrite — see [`docs/SWITCHING_TO_CLOUD.md`](docs/SWITCHING_TO_CLOUD.md).

---

## Quick start

Prerequisites: **Docker + Docker Compose** installed. That's it — no cloud account.

```bash
git clone https://github.com/apeksha-de/crypto-data-platform.git
cd crypto-data-platform

# 1. Start everything (LocalStack, Postgres, Airflow)
docker compose up -d

# 2. Create the S3 bucket in LocalStack
bash scripts/setup_localstack.sh

# 3. Open Airflow UI
open http://localhost:8080        # login: airflow / airflow

# 4. Trigger the DAG 'crypto_analytics_pipeline' from the UI,
#    or run it headless:
docker compose exec airflow-scheduler airflow dags trigger crypto_analytics_pipeline
```

To run the stages manually (without Airflow) for development:

```bash
python ingest/ingest.py                          # API -> Bronze (S3)
python glue_jobs/bronze_to_silver.py             # Bronze -> Silver (Spark)
python scripts/load_to_warehouse.py              # Silver -> Snowflake/Postgres
cd dbt_project && dbt build                       # Gold models + tests + snapshot
```

---

## Component overview

- **`ingest/ingest.py`** — idempotent ingestion with partitioned raw storage and event-time capture (the `ingested_at` watermark), so runs are replayable and late data can be handled downstream.
- **`glue_jobs/bronze_to_silver.py`** — PySpark transformation with an explicit schema (schema enforcement), `ROW_NUMBER()` deduplication keeping the latest record per coin, and controlled output file sizing (`coalesce`) to avoid the small-files problem.
- **`dbt_project/`** — layered models (`staging` → `marts`), an **incremental** fact model (`fct_price_history`), an **SCD2 snapshot** (`snap_coin_attributes`) tracking how coin attributes change over time, and **tests** (`unique`, `not_null`, `accepted_values`, relationships) that enforce data quality.
- **`dags/crypto_pipeline.py`** — the Airflow DAG: task dependencies, retries with exponential backoff, and a reconciliation check that fails the run if source and warehouse row counts diverge.

---

## Project structure

```
crypto-data-platform/
├── docker-compose.yml            # LocalStack + Postgres + Airflow
├── ingest/ingest.py              # API -> Bronze (S3)
├── glue_jobs/bronze_to_silver.py # Bronze -> Silver (PySpark)
├── scripts/
│   ├── setup_localstack.sh       # create S3 bucket
│   └── load_to_warehouse.py      # Silver -> warehouse
├── dbt_project/                  # staging, marts, snapshot, tests
├── dags/crypto_pipeline.py       # Airflow orchestration
└── docs/                         # architecture, cloud-switch, talking points
```

## License

MIT — use freely.
