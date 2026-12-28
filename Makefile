.PHONY: help setup test lint run extract load dbt dashboard export-raw up up-all dashboard-up down trigger logs clean

PYTHON ?= .venv/bin/python
PIPELINE ?= .venv/bin/retail-pipeline
DATE ?=

help:
	@echo "Targets:"
	@echo "  setup    Create .venv and install project + dev + dashboard dependencies"
	@echo "  test     Run unit, dbt integration and dashboard tests"
	@echo "  lint     Run Ruff"
	@echo "  run      Run extract -> load -> dbt build (DATE=YYYY-MM-DD optional)"
	@echo "  extract  Only extract raw snapshot"
	@echo "  load     Only load raw snapshot into DuckDB"
	@echo "  dbt      Run dbt build only"
	@echo "  dashboard  Run the Streamlit dashboard (http://localhost:8501)"
	@echo "  export-raw  Export raw tables to Parquet (OUTPUT_DIR=..., S3_URI=s3://...)"
	@echo "  up       Start local Airflow stack (docker compose up -d --build)"
	@echo "  up-all   Start Airflow stack + Streamlit dashboard (dashboard profile)"
	@echo "  dashboard-up  Start only the dashboard container against the Airflow volume"
	@echo "  down     Stop local Airflow stack and dashboard"
	@echo "  trigger  Unpause and trigger the Airflow DAG"
	@echo "  logs     Follow scheduler logs"
	@echo "  clean    Remove local data, caches and dbt artifacts"

setup:
	python3 -m venv .venv
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -e ".[dev,dashboard]"

test:
	.venv/bin/pytest

lint:
	.venv/bin/ruff check .

run:
	$(PIPELINE) run $(if $(DATE),--date $(DATE),)

extract:
	$(PIPELINE) extract $(if $(DATE),--date $(DATE),)

load:
	$(PIPELINE) load $(if $(DATE),--date $(DATE),)

dbt:
	$(PIPELINE) dbt build

dashboard:
	$(PYTHON) -m streamlit run dashboard/app.py

export-raw:
	$(PIPELINE) export-raw $(if $(OUTPUT_DIR),--output-dir $(OUTPUT_DIR),) $(if $(S3_URI),--s3-uri $(S3_URI),)

up:
	docker compose up -d --build

up-all:
	docker compose --profile dashboard up -d --build

dashboard-up:
	docker compose --profile dashboard up -d --build dashboard

down:
	docker compose --profile dashboard down

trigger:
	docker compose exec airflow-scheduler airflow dags unpause retail_analytics_pipeline
	docker compose exec airflow-scheduler airflow dags trigger retail_analytics_pipeline

logs:
	docker compose logs -f airflow-scheduler

clean:
	rm -rf data/raw data/warehouse data/dbt data/export dbt/retail_analytics/target dbt/retail_analytics/logs
	rm -rf .pytest_cache .ruff_cache
