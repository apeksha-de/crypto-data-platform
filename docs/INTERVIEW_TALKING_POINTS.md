# Interview Talking Points

Use this to talk about the project like an engineer who made deliberate choices — not someone who followed a tutorial. When an interviewer opens your GitHub, *you* drive the walkthrough. Here's the script and the follow-ups.

## The 60-second overview

*"It's an end-to-end pipeline on the modern data stack. It ingests live crypto market data from an API into an S3 data lake, transforms it through Bronze/Silver/Gold Medallion layers with PySpark, loads it into Snowflake, and models it with dbt — including an incremental fact, an SCD2 snapshot, and data-quality tests. The whole thing is orchestrated by Airflow. I built it to run fully locally with LocalStack and Postgres so anyone can reproduce it, but it's designed so switching to real AWS and Snowflake is pure config, not a rewrite."*

## Design decisions & the "why" behind each

**Why Medallion (Bronze/Silver/Gold)?**
Separation of concerns and replayability. Bronze is raw and immutable, so if I find a bug in transformation logic I can reprocess from source without re-hitting the API. Silver is where cleaning/typing/dedup happens. Gold is business-ready models. Each layer is a quality gate.

**Why an explicit Spark schema instead of inferring?**
Schema enforcement. Inference is convenient but silently accepts a malformed upstream payload and corrupts downstream types. An explicit schema fails fast — I'd rather the job error and retry than write bad data.

**How do you deduplicate?**
`ROW_NUMBER()` windowed by coin and date, ordered by ingest time descending, keep rank 1. It's the standard latest-record-per-key pattern — the same one I'd use in a Silver layer in production.

**Why an incremental dbt model?**
Cost and runtime. Rebuilding a growing fact table every run is wasteful; the incremental model only processes rows newer than the current max timestamp. At scale that's the difference between a 30-second run and a 30-minute one — and a real cloud bill.

**What's the SCD2 snapshot for?**
To track how a coin's attributes change over time — history preservation. dbt snapshots implement Type 2 declaratively: it manages valid-from/valid-to automatically. I implemented SCD2 manually in Spark at Accenture, so this shows the same concept done the modern-stack way.

**Where's the data quality?**
Three layers: source freshness checks (an SLA), dbt tests (`unique`, `not_null`, `relationships`, `accepted_range`), and a reconciliation task in Airflow that fails the run if warehouse counts look wrong — before dbt builds on bad data. This mirrors the quality/observability framework I built at Fractal that cut failures 35%.

**Why does the Airflow DAG have retries with backoff?**
The ingest step hits an external API — transient failures are expected. Exponential backoff lets transient issues self-heal without a human, while a persistent failure still surfaces after max retries.

## Follow-ups they might throw

- *"How would you handle late-arriving data?"* → I capture an event-time watermark (`ingested_at`) at ingest, so I can process by event time and, in a streaming version, use watermarks to bound how long I wait for late events. (Ties to my Kafka/Flink project.)
- *"How would you scale this to millions of rows?"* → Partition Silver by date for pruning, tune output file sizes to avoid small files, make the fact fully incremental, and size the Snowflake warehouse (or Spark cluster) to the load. Cluster/distribution keys on the big tables.
- *"What would you add for production readiness?"* → CI (dbt build on PRs via GitHub Actions), alerting on DAG failure and source-freshness breach, data contracts on the source schema, and a staging environment using Snowflake zero-copy clone.
- *"Why not just do it all in Spark / all in SQL?"* → Right tool per job: Spark for the heavy file-level transformation on the lake, dbt/SQL for the in-warehouse modeling where analysts can read and test it. That ELT split is the modern pattern.

## The honest framing (say this if asked about production experience)

*"My production experience is Azure — Databricks, ADF, Synapse, a 5TB Netezza migration. I built this on AWS + Snowflake + dbt deliberately, because the architecture is identical and I wanted hands-on with the modern-stack tooling that product teams use. The concepts — Medallion, SCD2, incremental processing, data-quality gates — carry straight over from my day job."*

That answer is confident, honest, and turns the "you're Azure-only" concern into a story about deliberate growth.
