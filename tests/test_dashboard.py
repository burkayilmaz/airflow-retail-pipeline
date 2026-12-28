"""Dashboard tests: read-only query layer and Streamlit AppTest smoke test."""

from __future__ import annotations

import copy
from pathlib import Path

import duckdb
import pytest
from streamlit.testing.v1 import AppTest
from test_dbt_integration import (
    DAY,
    DAY_2,
    fixture_carts,
    fixture_products,
    write_fixture_snapshot,
)

from retail_pipeline.config import Settings
from retail_pipeline.dashboard_data import (
    DashboardDataError,
    connect_read_only,
    get_basket_size_bands,
    get_categories,
    get_category_performance,
    get_inventory_health,
    get_overview_metrics,
    get_product_history,
    get_products,
    get_recent_product_changes,
    get_scd_products,
)
from retail_pipeline.load import load_snapshot
from retail_pipeline.pipeline import run_dbt

DBT_PROJECT_DIR = Path(__file__).resolve().parents[1] / "dbt" / "retail_analytics"
APP_PATH = Path(__file__).resolve().parents[1] / "dashboard" / "app.py"


@pytest.fixture(scope="module")
def warehouse_path(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Build a two-day warehouse where Mascara changes price and stock on day two."""
    data_dir = tmp_path_factory.mktemp("dashboard_data")
    settings = Settings(
        data_dir=data_dir / "data",
        api_base_url="https://api.test",
        dbt_project_dir=DBT_PROJECT_DIR,
    )
    day1_products = fixture_products()
    carts = fixture_carts()
    write_fixture_snapshot(settings, DAY, products=day1_products, carts=carts)
    load_snapshot(DAY, settings=settings)
    run_dbt("build", settings=settings)

    day2_products = copy.deepcopy(day1_products)
    day2_products[0].update({"price": 12.5, "stock": 15, "availabilityStatus": "Low Stock"})
    write_fixture_snapshot(settings, DAY_2, products=day2_products, carts=carts)
    load_snapshot(DAY_2, settings=settings)
    run_dbt("build", settings=settings)
    return settings.warehouse_path


# ---------------------------------------------------------------------------
# Query layer
# ---------------------------------------------------------------------------
def test_overview_metrics_roll_up_marts_and_scd_history(warehouse_path: Path) -> None:
    metrics = get_overview_metrics(warehouse_path)

    assert metrics["products"] == 3
    assert metrics["carts"] == 2
    assert metrics["units_sold"] == 4
    assert metrics["gross_revenue"] == pytest.approx(140.0)
    assert metrics["net_revenue"] == pytest.approx(118.0)
    assert metrics["discount_amount"] == pytest.approx(22.0)
    assert metrics["discount_rate"] == pytest.approx(22.0 / 140.0)
    assert metrics["avg_basket_value"] == pytest.approx(59.0)
    assert metrics["low_stock_products"] == 2
    assert metrics["out_of_stock_products"] == 0
    assert metrics["scd_versions"] == 4
    assert metrics["products_with_history"] == 1
    assert metrics["latest_snapshot_date"] == DAY_2
    assert metrics["snapshot_days"] == 2


def test_category_performance_and_filter_options(warehouse_path: Path) -> None:
    categories = get_category_performance(warehouse_path)

    assert [row["category"] for row in categories] == ["electronics", "beauty"]
    assert categories[0]["net_revenue"] == pytest.approx(80.0)
    assert categories[1]["net_revenue"] == pytest.approx(38.0)
    assert categories[1]["discount_rate"] == pytest.approx(0.05)
    assert get_categories(warehouse_path) == ["beauty", "electronics"]


def test_inventory_health_groups_products_by_stock_status(warehouse_path: Path) -> None:
    rows = get_inventory_health(warehouse_path)

    assert [row["stock_status"] for row in rows] == ["Healthy", "Low Stock"]
    assert rows[0]["products"] == 1
    assert rows[0]["total_stock"] == 50
    assert rows[0]["inventory_value"] == pytest.approx(5000.0)
    assert rows[1]["products"] == 2
    assert rows[1]["total_stock"] == 20
    assert rows[1]["inventory_value"] == pytest.approx(287.5)


def test_basket_size_bands_are_ordered_and_aggregated(warehouse_path: Path) -> None:
    bands = get_basket_size_bands(warehouse_path)

    assert [row["basket_size_band"] for row in bands] == ["Single item", "Small basket (2-3)"]
    assert bands[0]["carts"] == 1
    assert bands[0]["net_revenue"] == pytest.approx(80.0)
    assert bands[0]["avg_discount_rate"] == pytest.approx(0.2)
    assert bands[1]["carts"] == 1
    assert bands[1]["net_revenue"] == pytest.approx(38.0)
    assert bands[1]["avg_discount_rate"] == pytest.approx(0.05)


def test_products_query_filters_search_and_orders_by_revenue(warehouse_path: Path) -> None:
    all_products = get_products(warehouse_path)
    assert [row["title"] for row in all_products] == ["Headphones", "Eyeshadow", "Mascara"]
    assert all_products[0]["revenue_rank_overall"] == 1
    assert all_products[0]["net_revenue"] == pytest.approx(80.0)

    beauty = get_products(warehouse_path, category="beauty")
    assert [row["title"] for row in beauty] == ["Eyeshadow", "Mascara"]
    assert [row["revenue_rank_in_category"] for row in beauty] == [1, 2]

    low_stock = get_products(warehouse_path, stock_status="Low Stock")
    assert [row["title"] for row in low_stock] == ["Eyeshadow", "Mascara"]

    searched = get_products(warehouse_path, search="essence")
    assert [row["title"] for row in searched] == ["Mascara"]

    combined = get_products(warehouse_path, category="beauty", search="eye")
    assert [row["title"] for row in combined] == ["Eyeshadow"]

    assert len(get_products(warehouse_path, limit=1)) == 1
    assert get_products(warehouse_path, search="does-not-exist") == []


def test_scd_products_and_product_history_expose_price_change(warehouse_path: Path) -> None:
    products = get_scd_products(warehouse_path)

    assert len(products) == 3
    mascara = products[0]
    assert mascara["product_id"] == 1
    assert mascara["title"] == "Mascara"
    assert mascara["versions"] == 2
    assert mascara["latest_version"] == 2
    assert {row["product_id"] for row in products} == {1, 2, 3}

    history = get_product_history(warehouse_path, 1)
    assert len(history) == 2
    assert [row["version_number"] for row in history] == [1, 2]
    assert [row["price"] for row in history] == [10.0, 12.5]
    assert [row["stock"] for row in history] == [100, 15]
    assert [row["stock_status"] for row in history] == ["Healthy", "Low Stock"]
    assert [row["is_current"] for row in history] == [False, True]
    assert history[0]["valid_to"] is not None
    assert history[0]["valid_to"] == history[1]["valid_from"]
    assert history[1]["valid_to"] is None

    unchanged = get_product_history(warehouse_path, 2)
    assert len(unchanged) == 1
    assert unchanged[0]["is_current"] is True


def test_recent_changes_log_diffs_price_and_stock(warehouse_path: Path) -> None:
    changes = get_recent_product_changes(warehouse_path)

    assert len(changes) == 1
    change = changes[0]
    assert change["product_id"] == 1
    assert change["title"] == "Mascara"
    assert change["version_number"] == 2
    assert change["prev_price"] == pytest.approx(10.0)
    assert change["price"] == pytest.approx(12.5)
    assert change["price_change"] == pytest.approx(2.5)
    assert change["prev_net_price"] == pytest.approx(9.0)
    assert change["net_price"] == pytest.approx(11.25)
    assert change["net_price_change"] == pytest.approx(2.25)
    assert change["prev_discount_percentage"] == pytest.approx(10.0)
    assert change["discount_percentage"] == pytest.approx(10.0)
    assert change["discount_change"] == pytest.approx(0.0)
    assert change["prev_stock"] == 100
    assert change["stock"] == 15
    assert change["stock_change"] == -85
    assert change["prev_stock_status"] == "Healthy"
    assert change["stock_status"] == "Low Stock"


def test_missing_or_uninitialized_warehouse_raises_clear_error(tmp_path: Path) -> None:
    with pytest.raises(DashboardDataError, match="Warehouse not found"):
        connect_read_only(tmp_path / "missing.duckdb")
    with pytest.raises(DashboardDataError, match="Warehouse not found"):
        get_overview_metrics(tmp_path / "missing.duckdb")

    empty = tmp_path / "empty.duckdb"
    duckdb.connect(str(empty)).close()
    with pytest.raises(DashboardDataError, match="Warehouse query failed"):
        get_overview_metrics(empty)


# ---------------------------------------------------------------------------
# Streamlit app smoke tests
# ---------------------------------------------------------------------------
def test_app_renders_kpis_tables_and_scd_history(
    warehouse_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RETAIL_WAREHOUSE_PATH", str(warehouse_path))

    at = AppTest.from_file(str(APP_PATH), default_timeout=60).run()

    assert not at.exception
    assert [title.value for title in at.title] == ["Retail Analytics Dashboard"]
    assert [tab.label for tab in at.tabs] == [
        "Overview",
        "Categories",
        "Products",
        "Price history (SCD2)",
    ]
    kpi_values = [metric.value for metric in at.metric[:4]]
    assert kpi_values == ["$118.00", "$140.00", "$22.00", "4"]
    metric_by_label = {metric.label: metric.value for metric in at.metric}
    assert metric_by_label["Versions recorded"] == "2"
    assert metric_by_label["Current net price"] == "$11.25"
    assert len(at.dataframe) >= 5
    assert "Detected changes across all products" in [sub.value for sub in at.subheader]
    assert any("Avg basket" in caption.value for caption in at.caption)


def test_app_reports_missing_warehouse_without_crashing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RETAIL_WAREHOUSE_PATH", str(tmp_path / "missing.duckdb"))

    at = AppTest.from_file(str(APP_PATH), default_timeout=60).run()

    assert not at.exception
    assert at.error
    assert "Warehouse not found" in at.error[0].value
