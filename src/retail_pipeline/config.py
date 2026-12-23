"""Application configuration loaded from environment variables with safe local defaults."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

PACKAGE_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DBT_PROJECT_DIR = PACKAGE_ROOT / "dbt" / "retail_analytics"


@dataclass(frozen=True)
class Settings:
    """Runtime settings shared by the extractor, loader and dbt runner."""

    data_dir: Path
    api_base_url: str = "https://dummyjson.com"
    request_timeout: int = 30
    dbt_project_dir: Path = DEFAULT_DBT_PROJECT_DIR

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def warehouse_dir(self) -> Path:
        return self.data_dir / "warehouse"

    @property
    def warehouse_path(self) -> Path:
        override = os.getenv("RETAIL_WAREHOUSE_PATH")
        if override:
            return Path(override).expanduser().resolve()
        return self.warehouse_dir / "retail.duckdb"

    @property
    def dbt_profiles_dir(self) -> Path:
        return self.dbt_project_dir


def get_settings() -> Settings:
    """Build settings from the current environment.

    Defaults keep local development zero-config (``./data`` next to the repo), while
    Docker/Airflow override paths through environment variables.
    """
    data_dir = Path(os.getenv("RETAIL_DATA_DIR", "./data")).expanduser().resolve()
    dbt_project_dir = Path(
        os.getenv("RETAIL_DBT_PROJECT_DIR", str(DEFAULT_DBT_PROJECT_DIR))
    ).expanduser().resolve()
    return Settings(
        data_dir=data_dir,
        api_base_url=os.getenv("RETAIL_API_BASE_URL", "https://dummyjson.com").rstrip("/"),
        request_timeout=int(os.getenv("RETAIL_REQUEST_TIMEOUT", "30")),
        dbt_project_dir=dbt_project_dir,
    )
