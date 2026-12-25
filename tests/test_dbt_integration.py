"""Offline integration test: raw snapshot -> DuckDB loader -> dbt build -> mart assertions."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import duckdb
import pytest

from retail_pipeline.config import Settings
from retail_pipeline.load import load_snapshot
from retail_pipeline.pipeline import run_dbt

DBT_PROJECT_DIR = Path(__file__).resolve().parents[1] / "dbt" / "retail_analytics"
DAY = "2026-01-15"
DAY_2 = "2026-01-16"


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(
        data_dir=tmp_path / "data",
        api_base_url="https://api.test",
        dbt_project_dir=DBT_PROJECT_DIR,
    )


def fixture_products() -> list[dict]:
    return [
        {
            "id": 1,
            "title": "Mascara",
            "category": "beauty",
            "price": 10.0,
            "discountPercentage": 10.0,
            "rating": 4.5,
            "stock": 100,
            "brand": "Essence",
            "sku": "BEA-001",
            "availabilityStatus": "In Stock",
        },
        {
            "id": 2,
            "title": "Eyeshadow",
            "category": "beauty",
            "price": 20.0,
            "discountPercentage": 0.0,
            "rating": 4.0,
            "stock": 5,
            "availabilityStatus": "Low Stock",
        },
        {
            "id": 3,
            "title": "Headphones",
            "category": "electronics",
            "price": 100.0,
            "discountPercentage": 20.0,
            "rating": 4.8,
            "stock": 50,
            "brand": "Sony",
            "sku": "ELE-001",
            "availabilityStatus": "In Stock",
        },
    ]


def fixture_carts() -> list[dict]:
    return [
        {
            "id": 1,
            "userId": 1,
            "total": 40.0,
            "discountedTotal": 38.0,
            "totalProducts": 2,
            "totalQuantity": 3,
            "products": [
                {
                    "id": 1,
                    "title": "Mascara",
                    "price": 10.0,
                    "quantity": 2,
                    "total": 20.0,
                    "discountPercentage": 10.0,
                    "discountedTotal": 18.0,
                },
                {
                    "id": 2,
                    "title": "Eyeshadow",
                    "price": 20.0,
                    "quantity": 1,
                    "total": 20.0,
                    "discountPercentage": 0.0,
                    "discountedTotal": 20.0,
                },
            ],
        },
        {
            "id": 2,
            "userId": 2,
            "total": 100.0,
            "discountedTotal": 80.0,
            "totalProducts": 1,
            "totalQuantity": 1,
            "products": [
                {
                    "id": 3,
                    "title": "Headphones",
                    "price": 100.0,
                    "quantity": 1,
                    "total": 100.0,
                    "discountPercentage": 20.0,
                    "discountedTotal": 80.0,
                }
            ],
        },
    ]


def write_fixture_snapshot(
    settings: Settings,
    day: str = DAY,
    products: list[dict] | None = None,
    carts: list[dict] | None = None,
) -> None:
    products = products if products is not None else fixture_products()
    carts = carts if carts is not None else fixture_carts()
    partition = settings.raw_dir / f"ingestion_date={day}"
    partition.mkdir(parents=True, exist_ok=True)

    manifest = {
        "ingestion_date": day,
        "source_api": settings.api_base_url,
        "sources": {
            "products": {"file": "products.json", "record_count": len(products)},
            "carts": {"file": "carts.json", "record_count": len(carts)},
        },
    }
    (partition / "products.json").write_text(json.dumps(products))
    (partition / "carts.json").write_text(json.dumps(carts))
    (partition / "_manifest.json").write_text(json.dumps(manifest))


def test_end_to_end_load_and_dbt_build(settings: Settings) -> None:
    write_fixture_snapshot(settings)
    load_snapshot(DAY, settings=settings)

    run_dbt("build", settings=settings)

    with duckdb.connect(str(settings.warehouse_path), read_only=True) as con:
        categories = {
            row[0]: row[1:]
            for row in con.execute(
                """
                select category, products_in_catalog, units_sold, gross_revenue,
                       net_revenue, discount_amount, total_stock, inventory_value
                from marts.mart_category_performance
                order by category
                """
            ).fetchall()
        }
        assert categories["beauty"] == (2, 3, 40.0, 38.0, 2.0, 105, 1100.0)
        assert categories["electronics"] == (1, 1, 100.0, 80.0, 20.0, 50, 5000.0)

        ranks = dict(
            con.execute(
                "select title, revenue_rank_overall from marts.mart_product_performance"
            ).fetchall()
        )
        assert ranks == {"Headphones": 1, "Eyeshadow": 2, "Mascara": 3}

        bands = dict(
            con.execute(
                "select cart_id, basket_size_band from marts.mart_cart_summary order by cart_id"
            ).fetchall()
        )
        assert bands == {1: "Small basket (2-3)", 2: "Single item"}

        stock_statuses = dict(
            con.execute("select title, stock_status from marts.dim_products").fetchall()
        )
        assert stock_statuses["Eyeshadow"] == "Low Stock"
        assert stock_statuses["Mascara"] == "Healthy"


def test_scd_type_2_tracks_product_price_and_stock_history(settings: Settings) -> None:
    day1_products = fixture_products()
    carts = fixture_carts()
    write_fixture_snapshot(settings, DAY, products=day1_products, carts=carts)
    load_snapshot(DAY, settings=settings)
    run_dbt("build", settings=settings)

    with duckdb.connect(str(settings.warehouse_path), read_only=True) as con:
        initial = con.execute(
            """
            select product_id, version_number, is_current, valid_to
            from marts.dim_products_scd
            order by product_id
            """
        ).fetchall()
    assert [(row[0], row[1], row[2], row[3]) for row in initial] == [
        (1, 1, True, None),
        (2, 1, True, None),
        (3, 1, True, None),
    ]

    day2_products = copy.deepcopy(day1_products)
    # Mascara: price and stock changed and its stock status moved Healthy -> Low Stock.
    day2_products[0].update({"price": 12.5, "stock": 15, "availabilityStatus": "Low Stock"})
    # Headphones: only stock changed; Eyeshadow is intentionally untouched.
    day2_products[2].update({"stock": 40})
    write_fixture_snapshot(settings, DAY_2, products=day2_products, carts=carts)
    load_snapshot(DAY_2, settings=settings)
    run_dbt("build", settings=settings)

    with duckdb.connect(str(settings.warehouse_path), read_only=True) as con:
        rows = con.execute(
            """
            select product_id, version_number, title, price, stock, stock_status,
                   valid_from, valid_to, is_current
            from marts.dim_products_scd
            order by product_id, version_number
            """
        ).fetchall()
        current_count = con.execute(
            "select count(*) from marts.dim_products_scd where is_current"
        ).fetchone()[0]
        snapshot_count = con.execute(
            "select count(*) from snapshots.products_snapshot"
        ).fetchone()[0]

    assert len(rows) == 5
    assert current_count == 3
    assert snapshot_count == 5

    by_product: dict[int, list] = {}
    for row in rows:
        by_product.setdefault(row[0], []).append(row)

    mascara = by_product[1]
    assert len(mascara) == 2
    assert mascara[0][1:6] == (1, "Mascara", 10.0, 100, "Healthy")
    assert mascara[1][1:6] == (2, "Mascara", 12.5, 15, "Low Stock")
    assert mascara[0][8] is False
    assert mascara[0][7] is not None
    assert mascara[1][8] is True
    assert mascara[1][7] is None
    assert mascara[0][7] == mascara[1][6]
    assert mascara[0][6] < mascara[0][7]

    eyeshadow = by_product[2]
    assert len(eyeshadow) == 1
    assert eyeshadow[0][1] == 1
    assert eyeshadow[0][8] is True

    headphones = by_product[3]
    assert len(headphones) == 2
    assert headphones[0][4] == 50
    assert headphones[1][4] == 40
    assert headphones[0][7] == headphones[1][6]

    # Re-running dbt build on unchanged data must not create additional versions.
    run_dbt("build", settings=settings)
    with duckdb.connect(str(settings.warehouse_path), read_only=True) as con:
        assert (
            con.execute("select count(*) from marts.dim_products_scd").fetchone()[0] == 5
        )
        assert (
            con.execute(
                "select count(*) from marts.dim_products_scd where is_current"
            ).fetchone()[0]
            == 3
        )
        history = con.execute(
            """
            select valid_from, valid_to, price, stock, stock_status
            from marts.dim_products_scd
            where product_id = 1
            order by version_number
            """
        ).fetchall()

    assert len(history) == 2
    assert history[0][2:5] == (10.0, 100, "Healthy")
    assert history[1][2:5] == (12.5, 15, "Low Stock")
