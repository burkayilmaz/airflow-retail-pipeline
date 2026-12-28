"""Tests for the cloud export handoff: Parquet export, S3 upload and dbt cloud targets."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import duckdb
import pytest
import yaml
from test_dbt_integration import DAY, fixture_carts, fixture_products, write_fixture_snapshot

from retail_pipeline.cli import main
from retail_pipeline.cloud_export import (
    CloudExportError,
    ExportResult,
    export_raw_parquet,
    parse_s3_uri,
    upload_export_to_s3,
)
from retail_pipeline.config import Settings
from retail_pipeline.load import load_snapshot

DBT_PROJECT_DIR = Path(__file__).resolve().parents[1] / "dbt" / "retail_analytics"


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    settings = Settings(
        data_dir=tmp_path / "data",
        api_base_url="https://api.test",
        dbt_project_dir=DBT_PROJECT_DIR,
    )
    write_fixture_snapshot(settings, DAY, fixture_products(), fixture_carts())
    load_snapshot(DAY, settings=settings)
    return settings


class FakeS3Client:
    def __init__(self, fail_on: str | None = None) -> None:
        self.calls: list[tuple[str, str, str]] = []
        self.fail_on = fail_on

    def upload_file(self, filename: str, bucket: str, key: str) -> None:
        self.calls.append((filename, bucket, key))
        if self.fail_on and self.fail_on in key:
            raise RuntimeError("AccessDenied")


# ---------------------------------------------------------------------------
# Parquet export
# ---------------------------------------------------------------------------
def test_export_raw_parquet_writes_three_tables(settings: Settings, tmp_path: Path) -> None:
    export = export_raw_parquet(settings, output_dir=tmp_path / "export")

    assert export.row_counts == {
        "products_snapshots": 3,
        "carts_snapshots": 2,
        "cart_items_snapshots": 3,
    }
    assert set(export.files) == set(export.row_counts)
    for table, path in export.files.items():
        assert path == tmp_path / "export" / "raw" / f"{table}.parquet"
        assert path.exists()
        assert path.stat().st_size > 0

    with duckdb.connect() as con:
        products_path = export.files["products_snapshots"].as_posix()
        rows = con.execute(
            f"""
            select product_id, title, ingestion_date::VARCHAR, loaded_at is not null
            from read_parquet('{products_path}')
            order by product_id
            """
        ).fetchall()
        columns = {
            row[0]
            for row in con.execute(
                f"describe select * from read_parquet('{products_path}')"
            ).fetchall()
        }
    assert rows == [
        (1, "Mascara", DAY, True),
        (2, "Eyeshadow", DAY, True),
        (3, "Headphones", DAY, True),
    ]
    assert {"ingestion_date", "product_id", "title", "price", "loaded_at"} <= columns


def test_export_raw_parquet_defaults_to_data_dir_export(
    settings: Settings,
) -> None:
    export = export_raw_parquet(settings)

    assert export.output_dir == settings.data_dir / "export"
    assert all(path.exists() for path in export.files.values())
    assert export.row_counts["products_snapshots"] == 3


def test_export_raw_parquet_missing_warehouse_raises(tmp_path: Path) -> None:
    empty_settings = Settings(
        data_dir=tmp_path / "data",
        api_base_url="https://api.test",
        dbt_project_dir=DBT_PROJECT_DIR,
    )

    with pytest.raises(CloudExportError, match="Warehouse not found"):
        export_raw_parquet(empty_settings, output_dir=tmp_path / "out")


def test_export_raw_parquet_empty_warehouse_raises(tmp_path: Path) -> None:
    empty_settings = Settings(
        data_dir=tmp_path / "data",
        api_base_url="https://api.test",
        dbt_project_dir=DBT_PROJECT_DIR,
    )
    empty_settings.warehouse_path.parent.mkdir(parents=True, exist_ok=True)
    duckdb.connect(str(empty_settings.warehouse_path)).close()

    with pytest.raises(CloudExportError, match="Could not export raw tables"):
        export_raw_parquet(empty_settings, output_dir=tmp_path / "out")


# ---------------------------------------------------------------------------
# S3 URI parsing & upload
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        ("s3://retail-bucket", ("retail-bucket", "")),
        ("s3://retail-bucket/", ("retail-bucket", "")),
        ("s3://retail-bucket/warehouse/raw/", ("retail-bucket", "warehouse/raw")),
    ],
)
def test_parse_s3_uri(uri: str, expected: tuple[str, str]) -> None:
    assert parse_s3_uri(uri) == expected


def test_parse_s3_uri_rejects_invalid_values() -> None:
    with pytest.raises(CloudExportError, match="Expected an s3:// URI"):
        parse_s3_uri("https://example.com/bucket")
    with pytest.raises(CloudExportError, match="missing a bucket"):
        parse_s3_uri("s3:///prefix")


def test_upload_export_to_s3_uploads_all_tables(settings: Settings, tmp_path: Path) -> None:
    export = export_raw_parquet(settings, output_dir=tmp_path / "export")
    fake_s3 = FakeS3Client()

    uploaded = upload_export_to_s3(
        export,
        "s3://retail-bucket/exports/",
        s3_client=fake_s3,
    )

    assert uploaded == [
        "s3://retail-bucket/exports/raw/products_snapshots.parquet",
        "s3://retail-bucket/exports/raw/carts_snapshots.parquet",
        "s3://retail-bucket/exports/raw/cart_items_snapshots.parquet",
    ]
    assert [(Path(f).name, bucket, key) for f, bucket, key in fake_s3.calls] == [
        ("products_snapshots.parquet", "retail-bucket", "exports/raw/products_snapshots.parquet"),
        ("carts_snapshots.parquet", "retail-bucket", "exports/raw/carts_snapshots.parquet"),
        (
            "cart_items_snapshots.parquet",
            "retail-bucket",
            "exports/raw/cart_items_snapshots.parquet",
        ),
    ]
    assert all(Path(f).exists() for f, _, _ in fake_s3.calls)


def test_upload_export_to_s3_wraps_client_errors(settings: Settings, tmp_path: Path) -> None:
    export = export_raw_parquet(settings, output_dir=tmp_path / "export")
    fake_s3 = FakeS3Client(fail_on="carts_snapshots")

    with pytest.raises(CloudExportError, match="S3 upload failed.*carts_snapshots"):
        upload_export_to_s3(export, "s3://retail-bucket/exports", s3_client=fake_s3)


def test_upload_without_boto3_gives_install_hint(
    settings: Settings, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    export = export_raw_parquet(settings, output_dir=tmp_path / "export")
    monkeypatch.setitem(sys.modules, "boto3", None)

    with pytest.raises(CloudExportError, match="boto3 is required.*\\[cloud\\]"):
        upload_export_to_s3(export, "s3://retail-bucket/exports")


# ---------------------------------------------------------------------------
# CLI + cloud dbt targets
# ---------------------------------------------------------------------------
def test_cli_export_raw_prints_summary(
    settings: Settings,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr("retail_pipeline.cli.get_settings", lambda: settings)
    output_dir = tmp_path / "cli-export"

    exit_code = main(["export-raw", "--output-dir", str(output_dir)])

    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["output_dir"] == str(output_dir)
    assert payload["row_counts"] == {
        "products_snapshots": 3,
        "carts_snapshots": 2,
        "cart_items_snapshots": 3,
    }
    assert payload["uploaded"] == []
    assert set(payload["files"]) == {
        "products_snapshots",
        "carts_snapshots",
        "cart_items_snapshots",
    }
    assert all(Path(path).exists() for path in payload["files"].values())


def test_cli_export_raw_uploads_when_s3_uri_env_is_set(
    settings: Settings,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr("retail_pipeline.cli.get_settings", lambda: settings)
    monkeypatch.setenv("RETAIL_S3_URI", "s3://retail-bucket/exports")
    captured: dict = {}

    def fake_upload(export: ExportResult, s3_uri: str) -> list[str]:
        captured["uri"] = s3_uri
        captured["rows"] = export.row_counts
        return ["s3://retail-bucket/exports/raw/products_snapshots.parquet"]

    monkeypatch.setattr("retail_pipeline.cli.upload_export_to_s3", fake_upload)

    exit_code = main(["export-raw", "--output-dir", str(tmp_path / "cli-export")])

    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    assert captured["uri"] == "s3://retail-bucket/exports"
    assert captured["rows"]["products_snapshots"] == 3
    assert payload["uploaded"] == [
        "s3://retail-bucket/exports/raw/products_snapshots.parquet"
    ]


def test_dbt_profiles_define_local_and_cloud_targets() -> None:
    profiles = yaml.safe_load((DBT_PROJECT_DIR / "profiles.yml").read_text())
    outputs = profiles["retail_analytics"]["outputs"]

    assert {"dev", "bigquery", "snowflake"} <= set(outputs)
    assert outputs["dev"]["type"] == "duckdb"
    assert outputs["bigquery"]["type"] == "bigquery"
    assert outputs["bigquery"]["method"] == "service-account"
    assert outputs["snowflake"]["type"] == "snowflake"
    assert "RETAIL_BQ_PROJECT" in outputs["bigquery"]["project"]
    assert "RETAIL_SNOWFLAKE_ACCOUNT" in outputs["snowflake"]["account"]
