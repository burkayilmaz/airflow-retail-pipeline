.PHONY: help setup test lint run extract load dbt dashboard up down trigger logs clean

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
	@echo "  up       Start local Airflow stack (docker compose up -d --build)"
	@echo "  down     Stop local Airflow stack"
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

up:
	docker compose up -d --build

down:
	docker compose down

trigger:
	docker compose exec airflow-scheduler airflow dags unpause retail_analytics_pipeline
	docker compose exec airflow-scheduler airflow dags trigger retail_analytics_pipeline

logs:
	docker compose logs -f airflow-scheduler

clean:
	rm -rf data/raw data/warehouse data/dbt dbt/retail_analytics/target dbt/retail_analytics/logs
	rm -rf .pytest_cache .ruff_cache
