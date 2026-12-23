"""Shared pipeline steps used by both the Airflow DAG and the local CLI runner."""

from __future__ import annotations

import logging
import os
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path
from typing import Any

from retail_pipeline.config import Settings, get_settings
from retail_pipeline.extract import extract_snapshot
from retail_pipeline.load import load_snapshot

logger = logging.getLogger(__name__)


class DbtRunError(RuntimeError):
    """Raised when dbt exits with a non-zero status code."""


def _dbt_command_prefix() -> list[str]:
    candidate = Path(sys.executable).parent / "dbt"
    if candidate.exists():
        return [str(candidate)]
    found = shutil.which("dbt")
    if found:
        return [found]
    return [sys.executable, "-m", "dbt.cli.main"]


def run_dbt(
    command: str = "build",
    settings: Settings | None = None,
    extra_args: list[str] | None = None,
) -> None:
    """Run a dbt command against the configured warehouse and dbt project."""
    settings = settings or get_settings()
    target_dir = settings.data_dir / "dbt" / "target"
    log_dir = settings.data_dir / "dbt" / "logs"
    target_dir.mkdir(parents=True, exist_ok=True)
    log_dir.mkdir(parents=True, exist_ok=True)

    cmd = [
        *_dbt_command_prefix(),
        command,
        "--project-dir",
        str(settings.dbt_project_dir),
        "--profiles-dir",
        str(settings.dbt_profiles_dir),
        "--target",
        os.getenv("DBT_TARGET", "dev"),
        "--target-path",
        str(target_dir),
        "--log-path",
        str(log_dir),
    ]
    if extra_args:
        cmd.extend(extra_args)

    env = os.environ.copy()
    env["RETAIL_WAREHOUSE_PATH"] = str(settings.warehouse_path)
    env["DBT_PROFILES_DIR"] = str(settings.dbt_profiles_dir)

    logger.info("Running: %s", " ".join(cmd))
    try:
        subprocess.run(cmd, check=True, env=env)
    except subprocess.CalledProcessError as exc:
        raise DbtRunError(f"dbt {command} failed with exit code {exc.returncode}") from exc


def run_pipeline(
    ingestion_date: date | str | None = None,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Run extract -> load -> dbt build end-to-end for one ingestion date."""
    settings = settings or get_settings()

    extract_result = extract_snapshot(ingestion_date, settings=settings)
    load_result = load_snapshot(extract_result.ingestion_date, settings=settings)
    run_dbt("build", settings=settings)

    return {
        "ingestion_date": extract_result.ingestion_date,
        "raw_dir": str(extract_result.raw_dir),
        "warehouse_path": str(load_result.warehouse_path),
        "raw_row_counts": load_result.row_counts,
        "dbt_status": "success",
    }
