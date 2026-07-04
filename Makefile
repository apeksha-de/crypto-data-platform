# Convenience targets for the local pipeline.
.PHONY: up down setup run ingest silver load dbt clean logs

up:            ## Start LocalStack + Postgres + Airflow
	docker compose up -d

down:          ## Stop everything
	docker compose down

setup:         ## Create the S3 bucket in LocalStack
	bash scripts/setup_localstack.sh

run:           ## Trigger the full Airflow DAG
	docker compose exec airflow-scheduler airflow dags trigger crypto_analytics_pipeline

# --- Run stages manually (local dev, without Airflow) ---
ingest:
	python ingest/ingest.py
silver:
	python glue_jobs/bronze_to_silver.py
load:
	python scripts/load_to_warehouse.py
dbt:
	cd dbt_project && dbt deps && dbt snapshot && dbt run && dbt test

clean:         ## Remove containers + volumes
	docker compose down -v

logs:
	docker compose logs -f airflow-scheduler
