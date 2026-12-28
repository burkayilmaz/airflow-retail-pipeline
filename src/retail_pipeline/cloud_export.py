"""Cloud handoff helpers: export raw snapshot tables to Parquet and upload them to S3.

The same dbt models then build against a BigQuery or Snowflake target once the three raw
tables are loaded into the cloud warehouse's ``raw`` schema (see README "Cloud profile").
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from retail_pipeline.config import Settings, get_settings

logger = logging.getLogger(__name__)

RAW_TABLES: tuple[str, ...] = (
    "products_snapshots",
    "carts_snapshots",
    "cart_items_snapshots",
)


class CloudExportError(RuntimeError):
    """Raised when raw Parquet export or S3 upload fails."""


@dataclass(frozen=True)
class ExportResult:
    output_dir: Path
    files: dict[str, Path]
    row_counts: dict[str, int]


def _sql_quote(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def export_raw_parquet(
    settings: Settings | None = None,
    output_dir: Path | None = None,
) -> ExportResult:
    """Write the three raw snapshot tables from DuckDB to Parquet files.

    Output layout: ``<output_dir>/raw/<table>.parquet`` (default output dir:
    ``<data_dir>/export``).
    """
    settings = settings or get_settings()
    warehouse = settings.warehouse_path
    if not warehouse.exists():
        raise CloudExportError(
            f"Warehouse not found at {warehouse}. Run `make run` (or `retail-pipeline run`) first."
        )
    target_dir = Path(output_dir) if output_dir else settings.data_dir / "export"
    raw_dir = target_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    files: dict[str, Path] = {}
    row_counts: dict[str, int] = {}
    try:
        with duckdb.connect(str(warehouse), read_only=True) as con:
            for table in RAW_TABLES:
                target = raw_dir / f"{table}.parquet"
                con.execute(
                    f"COPY (SELECT * FROM raw.{table}) TO '{_sql_quote(target)}' "
                    "(FORMAT PARQUET)"
                )
                count = con.execute(f"SELECT count(*) FROM raw.{table}").fetchone()[0]
                files[table] = target
                row_counts[table] = int(count)
    except duckdb.Error as exc:
        raise CloudExportError(
            f"Could not export raw tables from {warehouse}: {exc}"
        ) from exc

    logger.info("Exported raw Parquet tables to %s: %s", raw_dir, row_counts)
    return ExportResult(output_dir=target_dir, files=files, row_counts=row_counts)


def parse_s3_uri(uri: str) -> tuple[str, str]:
    """Split an ``s3://bucket/prefix`` URI into ``(bucket, prefix)``."""
    raw = uri.strip()
    if not raw.startswith("s3://"):
        raise CloudExportError(f"Expected an s3:// URI, got {uri!r}")
    remainder = raw[len("s3://") :]
    bucket, _, prefix = remainder.partition("/")
    bucket = bucket.strip()
    if not bucket:
        raise CloudExportError(f"S3 URI is missing a bucket: {uri!r}")
    return bucket, prefix.strip("/")


def upload_export_to_s3(
    export: ExportResult,
    s3_uri: str,
    *,
    s3_client: Any | None = None,
) -> list[str]:
    """Upload exported Parquet files to ``s3://bucket/prefix/raw/<table>.parquet``.

    ``s3_client`` allows injecting a boto3-like client in tests; when omitted, boto3 is
    imported lazily so the default local workflow does not need the ``cloud`` extra.
    """
    bucket, prefix = parse_s3_uri(s3_uri)
    if s3_client is None:
        try:
            import boto3
        except ImportError as exc:
            raise CloudExportError(
                "boto3 is required for S3 uploads. Install it with "
                "`pip install -e \".[cloud]\"`."
            ) from exc
        s3_client = boto3.client("s3")

    uploaded: list[str] = []
    for table, path in export.files.items():
        key = "/".join(part for part in (prefix, "raw", f"{table}.parquet") if part)
        try:
            s3_client.upload_file(str(path), bucket, key)
        except Exception as exc:
            raise CloudExportError(f"S3 upload failed for s3://{bucket}/{key}: {exc}") from exc
        uploaded.append(f"s3://{bucket}/{key}")
        logger.info("Uploaded %s to s3://%s/%s", path, bucket, key)
    return uploaded
