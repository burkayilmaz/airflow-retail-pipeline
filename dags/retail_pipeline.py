"""Airflow DAG that runs the daily retail analytics pipeline end-to-end."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from retail_pipeline.config import get_settings
from retail_pipeline.extract import extract_snapshot
from retail_pipeline.load import load_snapshot
from retail_pipeline.notifications import notify_failure
from retail_pipeline.pipeline import run_dbt


def _extract_snapshot(ds: str, **_: object) -> dict:
    settings = get_settings()
    result = extract_snapshot(ds, settings=settings)
    return {
        "ingestion_date": result.ingestion_date,
        "record_counts": result.record_counts,
        "raw_dir": str(result.raw_dir),
    }


def _load_duckdb(ds: str, **_: object) -> dict:
    settings = get_settings()
    result = load_snapshot(ds, settings=settings)
    return {
        "ingestion_date": result.ingestion_date,
        "row_counts": result.row_counts,
        "warehouse_path": str(result.warehouse_path),
    }


def _dbt_build(ds: str, **_: object) -> dict:
    run_dbt("build", settings=get_settings())
    return {"ingestion_date": ds, "dbt_status": "success"}


default_args = {
    "owner": "burkay",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="retail_analytics_pipeline",
    description=(
        "Extract products/carts from DummyJSON, load the DuckDB raw schema and build dbt "
        "marts plus SCD Type 2 product history."
    ),
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["retail", "dbt", "duckdb", "etl"],
    doc_md=__doc__,
) as dag:
    start = EmptyOperator(task_id="start")

    extract_snapshot_task = PythonOperator(
        task_id="extract_snapshot",
        python_callable=_extract_snapshot,
    )

    load_duckdb_task = PythonOperator(
        task_id="load_duckdb",
        python_callable=_load_duckdb,
    )

    dbt_build_task = PythonOperator(
        task_id="dbt_build",
        python_callable=_dbt_build,
    )

    end = EmptyOperator(task_id="end")

    start >> extract_snapshot_task >> load_duckdb_task >> dbt_build_task >> end
