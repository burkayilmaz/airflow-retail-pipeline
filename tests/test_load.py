from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from retail_pipeline.config import Settings
from retail_pipeline.load import LoadError, connect, load_snapshot


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(data_dir=tmp_path / "data", api_base_url="https://api.test")


def write_snapshot(
    settings: Settings,
    day: str,
    products: list[dict],
    carts: list[dict],
    manifest_override: dict | None = None,
) -> Path:
    partition = settings.raw_dir / f"ingestion_date={day}"
    partition.mkdir(parents=True, exist_ok=True)
    (partition / "products.json").write_text(json.dumps(products))
    (partition / "carts.json").write_text(json.dumps(carts))
    manifest = manifest_override or {
        "ingestion_date": day,
        "source_api": settings.api_base_url,
        "sources": {
            "products": {"file": "products.json", "record_count": len(products)},
            "carts": {"file": "carts.json", "record_count": len(carts)},
        },
    }
    (partition / "_manifest.json").write_text(json.dumps(manifest))
    return partition


def sample_products(price: float = 9.99) -> list[dict]:
    return [
        {
            "id": 1,
            "title": "Mascara",
            "category": "beauty",
            "price": price,
            "discountPercentage": 10.5,
            "rating": 2.56,
            "stock": 99,
            "brand": "Essence",
            "sku": "BEA-ESS-MAS-001",
            "availabilityStatus": "In Stock",
        },
        {
            "id": 2,
            "title": "Eyeshadow",
            "category": "beauty",
            "price": 19.99,
            "stock": 34,
        },
    ]


def sample_carts() -> list[dict]:
    return [
        {
            "id": 10,
            "userId": 7,
            "total": 79.96,
            "discountedTotal": 69.99,
            "totalProducts": 2,
            "totalQuantity": 3,
            "products": [
                {"id": 1, "title": "Mascara", "price": 9.99, "quantity": 2, "total": 19.98},
                {
                    "id": 2,
                    "title": "Eyeshadow",
                    "price": 19.99,
                    "quantity": 1,
                    "total": 19.99,
                    "discountPercentage": 5.0,
                    "discountedTotal": 18.99,
                },
            ],
        }
    ]


def query_rows(warehouse: Path, sql: str) -> list[tuple]:
    with duckdb.connect(str(warehouse), read_only=True) as con:
        return con.execute(sql).fetchall()


def test_load_snapshot_creates_warehouse_and_tables(settings: Settings) -> None:
    write_snapshot(settings, "2026-12-23", sample_products(), sample_carts())

    result = load_snapshot("2026-12-23", settings=settings)

    assert result.warehouse_path.exists()
    assert result.row_counts == {
        "raw.products_snapshots": 2,
        "raw.carts_snapshots": 1,
        "raw.cart_items_snapshots": 2,
    }

    products = query_rows(
        result.warehouse_path,
        "SELECT product_id, title, price, stock, brand, availability_status "
        "FROM raw.products_snapshots ORDER BY product_id",
    )
    assert products[0] == (1, "Mascara", 9.99, 99, "Essence", "In Stock")
    assert products[1] == (2, "Eyeshadow", 19.99, 34, None, None)

    carts = query_rows(
        result.warehouse_path,
        "SELECT cart_id, user_id, total, discounted_total, total_quantity "
        "FROM raw.carts_snapshots",
    )
    assert carts == [(10, 7, 79.96, 69.99, 3)]

    items = query_rows(
        result.warehouse_path,
        "SELECT cart_id, line_number, product_id, quantity, total "
        "FROM raw.cart_items_snapshots ORDER BY line_number",
    )
    assert items == [(10, 1, 1, 2, 19.98), (10, 2, 2, 1, 19.99)]


def test_load_snapshot_is_idempotent_for_same_date(settings: Settings) -> None:
    write_snapshot(settings, "2026-12-23", sample_products(price=9.99), sample_carts())
    load_snapshot("2026-12-23", settings=settings)

    write_snapshot(settings, "2026-12-23", sample_products(price=12.50), sample_carts())
    load_snapshot("2026-12-23", settings=settings)

    warehouse = settings.warehouse_path
    assert query_rows(warehouse, "SELECT count(*) FROM raw.products_snapshots") == [(2,)]
    assert query_rows(
        warehouse, "SELECT price FROM raw.products_snapshots WHERE product_id = 1"
    ) == [(12.50,)]
    assert query_rows(warehouse, "SELECT count(*) FROM raw.cart_items_snapshots") == [(2,)]


def test_load_snapshot_appends_new_dates(settings: Settings) -> None:
    write_snapshot(settings, "2026-12-22", sample_products(price=9.99), sample_carts())
    write_snapshot(settings, "2026-12-23", sample_products(price=11.99), sample_carts())

    load_snapshot("2026-12-22", settings=settings)
    load_snapshot("2026-12-23", settings=settings)

    warehouse = settings.warehouse_path
    rows = query_rows(
        warehouse,
        "SELECT ingestion_date::VARCHAR, price FROM raw.products_snapshots "
        "WHERE product_id = 1 ORDER BY ingestion_date",
    )
    assert rows == [("2026-12-22", 9.99), ("2026-12-23", 11.99)]

    dates = query_rows(
        warehouse,
        "SELECT DISTINCT ingestion_date::VARCHAR FROM raw.carts_snapshots ORDER BY 1",
    )
    assert dates == [("2026-12-22",), ("2026-12-23",)]


def test_missing_partition_raises(settings: Settings) -> None:
    with pytest.raises(LoadError, match="Missing raw snapshot file"):
        load_snapshot("2026-12-23", settings=settings)


def test_manifest_count_mismatch_raises(settings: Settings) -> None:
    bad_manifest = {
        "sources": {
            "products": {"record_count": 99},
            "carts": {"record_count": 1},
        }
    }
    write_snapshot(settings, "2026-12-23", sample_products(), sample_carts(), bad_manifest)

    with pytest.raises(LoadError, match="do not match"):
        load_snapshot("2026-12-23", settings=settings)


def test_cart_missing_products_list_raises(settings: Settings) -> None:
    write_snapshot(
        settings,
        "2026-12-23",
        sample_products(),
        [{"id": 10, "userId": 7, "total": 10.0}],
    )

    with pytest.raises(LoadError, match="missing a 'products' list"):
        load_snapshot("2026-12-23", settings=settings)


def test_failed_reload_keeps_previous_rows(settings: Settings) -> None:
    write_snapshot(settings, "2026-12-23", sample_products(), sample_carts())
    result = load_snapshot("2026-12-23", settings=settings)

    bad_products = sample_products()
    bad_products[1]["id"] = None  # violates NOT NULL during insert
    write_snapshot(settings, "2026-12-23", bad_products, sample_carts())

    with pytest.raises(duckdb.ConstraintException):
        load_snapshot("2026-12-23", settings=settings)

    assert query_rows(result.warehouse_path, "SELECT count(*) FROM raw.products_snapshots") == [
        (2,)
    ]


def test_load_with_existing_connection(settings: Settings) -> None:
    write_snapshot(settings, "2026-12-23", sample_products(), sample_carts())
    con = connect(settings.warehouse_path)
    try:
        load_snapshot("2026-12-23", settings=settings, connection=con)
        assert con.execute("SELECT count(*) FROM raw.products_snapshots").fetchone() == (2,)
    finally:
        con.close()
