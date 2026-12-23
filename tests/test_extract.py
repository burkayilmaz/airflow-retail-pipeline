from __future__ import annotations

import json
from pathlib import Path

import pytest
import requests
import responses

from retail_pipeline.config import Settings
from retail_pipeline.extract import ExtractError, extract_snapshot


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(
        data_dir=tmp_path / "data",
        api_base_url="https://api.test",
        request_timeout=5,
    )


@pytest.fixture
def sample_payloads() -> tuple[dict, dict]:
    products = {
        "products": [
            {"id": 1, "title": "Mascara", "category": "beauty", "price": 9.99, "stock": 99},
            {"id": 2, "title": "Eyeshadow", "category": "beauty", "price": 19.99, "stock": 34},
        ],
        "total": 2,
    }
    carts = {
        "carts": [
            {
                "id": 1,
                "userId": 7,
                "total": 39.98,
                "discountedTotal": 34.99,
                "products": [{"id": 1, "quantity": 2, "price": 19.99}],
            }
        ],
        "total": 1,
    }
    return products, carts


def register_api(responses_mock: responses.RequestsMock, products: dict, carts: dict) -> None:
    responses_mock.get("https://api.test/products", json=products, status=200)
    responses_mock.get("https://api.test/carts", json=carts, status=200)


@responses.activate
def test_extract_snapshot_writes_dated_partition_and_manifest(
    settings: Settings, sample_payloads: tuple[dict, dict]
) -> None:
    register_api(responses, *sample_payloads)

    result = extract_snapshot("2026-12-23", settings=settings)

    partition = settings.raw_dir / "ingestion_date=2026-12-23"
    assert result.raw_dir == partition
    assert result.record_counts == {"products": 2, "carts": 1}
    assert json.loads((partition / "products.json").read_text()) == sample_payloads[0]["products"]
    assert json.loads((partition / "carts.json").read_text()) == sample_payloads[1]["carts"]

    manifest = json.loads((partition / "_manifest.json").read_text())
    assert manifest["ingestion_date"] == "2026-12-23"
    assert manifest["source_api"] == "https://api.test"
    assert manifest["sources"]["products"]["record_count"] == 2
    assert manifest["sources"]["carts"]["record_count"] == 1


@responses.activate
def test_extract_snapshot_is_idempotent_for_same_date(
    settings: Settings, sample_payloads: tuple[dict, dict]
) -> None:
    register_api(responses, *sample_payloads)
    extract_snapshot("2026-12-23", settings=settings)

    updated_products = {"products": [{"id": 3, "title": "Perfume", "price": 49.99}], "total": 1}
    register_api(responses, updated_products, sample_payloads[1])
    result = extract_snapshot("2026-12-23", settings=settings)

    partitions = list(settings.raw_dir.iterdir())
    assert partitions == [settings.raw_dir / "ingestion_date=2026-12-23"]
    assert result.record_counts["products"] == 1
    saved = json.loads((result.raw_dir / "products.json").read_text())
    assert saved == updated_products["products"]


@responses.activate
def test_different_dates_create_separate_partitions(
    settings: Settings, sample_payloads: tuple[dict, dict]
) -> None:
    register_api(responses, *sample_payloads)

    extract_snapshot("2026-12-22", settings=settings)
    extract_snapshot("2026-12-23", settings=settings)

    partitions = sorted(p.name for p in settings.raw_dir.iterdir())
    assert partitions == ["ingestion_date=2026-12-22", "ingestion_date=2026-12-23"]


@responses.activate
def test_http_error_raises_and_writes_no_partial_snapshot(
    settings: Settings, sample_payloads: tuple[dict, dict]
) -> None:
    responses.get("https://api.test/products", json=sample_payloads[0], status=200)
    responses.get("https://api.test/carts", json={"error": "boom"}, status=404)

    with pytest.raises(ExtractError, match="Unexpected status 404"):
        extract_snapshot("2026-12-23", settings=settings)

    assert not (settings.raw_dir / "ingestion_date=2026-12-23").exists()


@responses.activate
def test_missing_list_key_raises(settings: Settings, sample_payloads: tuple[dict, dict]) -> None:
    responses.get("https://api.test/products", json={"items": []}, status=200)
    responses.get("https://api.test/carts", json=sample_payloads[1], status=200)

    with pytest.raises(ExtractError, match="does not contain key 'products'"):
        extract_snapshot("2026-12-23", settings=settings)


@responses.activate
def test_empty_records_raise(settings: Settings, sample_payloads: tuple[dict, dict]) -> None:
    responses.get("https://api.test/products", json={"products": []}, status=200)
    responses.get("https://api.test/carts", json=sample_payloads[1], status=200)

    with pytest.raises(ExtractError, match="returned no records"):
        extract_snapshot("2026-12-23", settings=settings)


@responses.activate
def test_invalid_json_raises(settings: Settings, sample_payloads: tuple[dict, dict]) -> None:
    responses.get("https://api.test/products", body="not-json", status=200)
    responses.get("https://api.test/carts", json=sample_payloads[1], status=200)

    with pytest.raises(ExtractError, match="Invalid JSON"):
        extract_snapshot("2026-12-23", settings=settings)


@responses.activate
def test_record_without_id_raises(settings: Settings, sample_payloads: tuple[dict, dict]) -> None:
    responses.get(
        "https://api.test/products",
        json={"products": [{"title": "No ID"}]},
        status=200,
    )
    responses.get("https://api.test/carts", json=sample_payloads[1], status=200)

    with pytest.raises(ExtractError, match="missing an 'id' field"):
        extract_snapshot("2026-12-23", settings=settings)


@responses.activate
def test_connection_error_is_wrapped(settings: Settings) -> None:
    with pytest.raises(ExtractError, match="failed"):
        extract_snapshot("2026-12-23", settings=settings, session=requests.Session())
