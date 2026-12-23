from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

from retail_pipeline.cli import main
from retail_pipeline.config import Settings
from retail_pipeline.extract import ExtractResult
from retail_pipeline.load import LoadResult
from retail_pipeline.pipeline import DbtRunError, run_dbt, run_pipeline


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(
        data_dir=tmp_path / "data",
        api_base_url="https://api.test",
        dbt_project_dir=tmp_path / "dbt" / "retail_analytics",
    )


def test_run_pipeline_calls_steps_in_order(
    monkeypatch: pytest.MonkeyPatch, settings: Settings
) -> None:
    calls: list[str] = []

    def fake_extract(ingestion_date, settings=None):
        calls.append(f"extract:{ingestion_date}")
        return ExtractResult(
            ingestion_date="2026-12-23",
            raw_dir=settings.raw_dir / "ingestion_date=2026-12-23",
            manifest_path=settings.raw_dir / "ingestion_date=2026-12-23" / "_manifest.json",
            record_counts={"products": 2, "carts": 1},
        )

    def fake_load(ingestion_date, settings=None):
        calls.append(f"load:{ingestion_date}")
        return LoadResult(
            ingestion_date=ingestion_date,
            warehouse_path=settings.warehouse_path,
            row_counts={"raw.products_snapshots": 2},
        )

    def fake_dbt(command="build", settings=None, extra_args=None):
        calls.append(f"dbt:{command}")

    monkeypatch.setattr("retail_pipeline.pipeline.extract_snapshot", fake_extract)
    monkeypatch.setattr("retail_pipeline.pipeline.load_snapshot", fake_load)
    monkeypatch.setattr("retail_pipeline.pipeline.run_dbt", fake_dbt)

    result = run_pipeline("2026-12-23", settings=settings)

    assert calls == ["extract:2026-12-23", "load:2026-12-23", "dbt:build"]
    assert result["ingestion_date"] == "2026-12-23"
    assert result["raw_row_counts"] == {"raw.products_snapshots": 2}
    assert result["dbt_status"] == "success"


def test_run_dbt_invokes_cli_with_paths_and_env(
    monkeypatch: pytest.MonkeyPatch, settings: Settings
) -> None:
    captured: dict = {}

    def fake_run(cmd, check, env):
        captured["cmd"] = cmd
        captured["check"] = check
        captured["env"] = env

    monkeypatch.setattr("retail_pipeline.pipeline.subprocess.run", fake_run)

    run_dbt("test", settings=settings, extra_args=["--select", "marts"])

    cmd = captured["cmd"]
    assert cmd[1] == "test"
    assert "--project-dir" in cmd and str(settings.dbt_project_dir) in cmd
    assert "--target-path" in cmd and str(settings.data_dir / "dbt" / "target") in cmd
    assert cmd[-2:] == ["--select", "marts"]
    assert captured["check"] is True
    assert captured["env"]["RETAIL_WAREHOUSE_PATH"] == str(settings.warehouse_path)
    assert (settings.data_dir / "dbt" / "target").is_dir()
    assert (settings.data_dir / "dbt" / "logs").is_dir()


def test_run_dbt_raises_wrapped_error(monkeypatch: pytest.MonkeyPatch, settings: Settings) -> None:
    def fake_run(*args, **kwargs):
        raise subprocess.CalledProcessError(returncode=2, cmd=["dbt", "build"])

    monkeypatch.setattr("retail_pipeline.pipeline.subprocess.run", fake_run)

    with pytest.raises(DbtRunError, match="exit code 2"):
        run_dbt("build", settings=settings)


def test_cli_run_prints_summary(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(
        "retail_pipeline.cli.get_settings",
        lambda: Settings(data_dir=Path("/tmp/retail-test")),
    )
    monkeypatch.setattr(
        "retail_pipeline.cli.extract_snapshot",
        lambda date, settings=None: ExtractResult(
            ingestion_date="2026-12-23",
            raw_dir=Path("/tmp/retail-test/raw/ingestion_date=2026-12-23"),
            manifest_path=Path("/tmp/retail-test/raw/ingestion_date=2026-12-23/_manifest.json"),
            record_counts={"products": 194, "carts": 208},
        ),
    )
    monkeypatch.setattr(
        "retail_pipeline.cli.load_snapshot",
        lambda date, settings=None: LoadResult(
            ingestion_date=date,
            warehouse_path=Path("/tmp/retail-test/warehouse/retail.duckdb"),
            row_counts={"raw.products_snapshots": 194},
        ),
    )
    dbt_calls: list[str] = []
    monkeypatch.setattr(
        "retail_pipeline.cli.run_dbt",
        lambda command="build", settings=None, extra_args=None: dbt_calls.append(command),
    )

    exit_code = main(["run", "--date", "2026-12-23"])

    assert exit_code == 0
    assert dbt_calls == ["build"]
    payload = json.loads(capsys.readouterr().out)
    assert payload["ingestion_date"] == "2026-12-23"
    assert payload["dbt_status"] == "success"


def test_cli_run_skip_dbt(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(
        "retail_pipeline.cli.get_settings",
        lambda: Settings(data_dir=Path("/tmp/retail-test")),
    )
    monkeypatch.setattr(
        "retail_pipeline.cli.extract_snapshot",
        lambda date, settings=None: ExtractResult(
            ingestion_date="2026-12-23",
            raw_dir=Path("/tmp/raw"),
            manifest_path=Path("/tmp/raw/_manifest.json"),
            record_counts={"products": 1, "carts": 1},
        ),
    )
    monkeypatch.setattr(
        "retail_pipeline.cli.load_snapshot",
        lambda date, settings=None: LoadResult(
            ingestion_date=date,
            warehouse_path=Path("/tmp/retail.duckdb"),
            row_counts={"raw.products_snapshots": 1},
        ),
    )

    def fail_dbt(*args, **kwargs):
        raise AssertionError("dbt should not run when --skip-dbt is passed")

    monkeypatch.setattr("retail_pipeline.cli.run_dbt", fail_dbt)

    exit_code = main(["run", "--date", "2026-12-23", "--skip-dbt"])

    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    assert "dbt_status" not in payload
