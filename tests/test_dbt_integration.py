"""Offline integration test: raw snapshot -> DuckDB loader -> dbt build -> mart assertions."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from retail_pipeline.config import Settings
from retail_pipeline.load import load_snapshot
from retail_pipeline.pipeline import run_dbt

DBT_PROJECT_DIR = Path(__file__).resolve().parents[1] / "dbt" / "retail_analytics"
DAY = "2026-01-15"


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(
        data_dir=tmp_path / "data",
        api_base_url="https://api.test",
        dbt_project_dir=DBT_PROJECT_DIR,
    )


def write_fixture_snapshot(settings: Settings) -> None:
    partition = settings.raw_dir / f"ingestion_date={DAY}"
    partition.mkdir(parents=True, exist_ok=True)

    products = [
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
    carts = [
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
    manifest = {
        "ingestion_date": DAY,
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
