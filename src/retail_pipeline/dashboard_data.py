"""Read-only warehouse queries used by the Streamlit dashboard.

Every helper opens its own short-lived read-only DuckDB connection, so the dashboard
never blocks the pipeline's writer and always reflects the latest completed run.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb

MAX_PRODUCT_ROWS = 500


class DashboardDataError(RuntimeError):
    """Raised when the warehouse file is missing or cannot serve dashboard queries."""


def connect_read_only(warehouse_path: Path) -> duckdb.DuckDBPyConnection:
    """Open the DuckDB warehouse in read-only mode with a helpful error if it is missing."""
    path = Path(warehouse_path)
    if not path.exists():
        raise DashboardDataError(
            f"Warehouse not found at {path}. Run `make run` (or `retail-pipeline run`) first."
        )
    try:
        return duckdb.connect(str(path), read_only=True)
    except duckdb.Error as exc:
        raise DashboardDataError(f"Could not open warehouse {path}: {exc}") from exc


def _fetch(
    warehouse_path: Path,
    sql: str,
    params: list[Any] | None = None,
) -> list[dict[str, Any]]:
    try:
        with connect_read_only(warehouse_path) as con:
            cursor = con.execute(sql, params or [])
            columns = [column[0] for column in cursor.description or []]
            rows = cursor.fetchall()
        return [dict(zip(columns, row, strict=True)) for row in rows]
    except duckdb.Error as exc:
        raise DashboardDataError(
            f"Warehouse query failed: {exc}. Run `make run` to rebuild the marts."
        ) from exc


def get_overview_metrics(warehouse_path: Path) -> dict[str, Any]:
    """Headline KPIs across the marts plus SCD2 history counters."""
    rows = _fetch(
        warehouse_path,
        """
        select
            (select count(*) from marts.dim_products) as products,
            (select count(*) from marts.mart_cart_summary) as carts,
            (
                select coalesce(sum(units_sold), 0)
                from marts.mart_category_performance
            ) as units_sold,
            (
                select coalesce(sum(gross_revenue), 0)
                from marts.mart_category_performance
            ) as gross_revenue,
            (
                select coalesce(sum(net_revenue), 0)
                from marts.mart_category_performance
            ) as net_revenue,
            (
                select coalesce(sum(discount_amount), 0)
                from marts.mart_category_performance
            ) as discount_amount,
            (
                select coalesce(avg(discounted_total), 0)
                from marts.mart_cart_summary
            ) as avg_basket_value,
            (
                select count(*)
                from marts.dim_products
                where stock_status = 'Low Stock'
            ) as low_stock_products,
            (
                select count(*)
                from marts.dim_products
                where stock_status = 'Out of Stock'
            ) as out_of_stock_products,
            (select count(*) from marts.dim_products_scd) as scd_versions,
            (
                select count(*)
                from (
                    select product_id
                    from marts.dim_products_scd
                    group by product_id
                    having count(*) > 1
                )
            ) as products_with_history,
            (select max(snapshot_date) from marts.dim_products) as latest_snapshot_date,
            (
                select count(distinct ingestion_date)
                from raw.products_snapshots
            ) as snapshot_days
        """,
    )
    metrics = rows[0]
    latest = metrics["latest_snapshot_date"]
    metrics["latest_snapshot_date"] = (
        latest.isoformat() if hasattr(latest, "isoformat") else latest
    )
    gross = metrics["gross_revenue"] or 0.0
    metrics["discount_rate"] = metrics["discount_amount"] / gross if gross else 0.0
    return metrics


def get_category_performance(warehouse_path: Path) -> list[dict[str, Any]]:
    """Category rollup ordered by net revenue (highest first)."""
    return _fetch(
        warehouse_path,
        """
        select
            category,
            products_in_catalog,
            carts_with_category,
            units_sold,
            gross_revenue,
            net_revenue,
            discount_amount,
            discount_rate,
            avg_selling_price,
            avg_rating,
            total_stock,
            inventory_value,
            inventory_to_revenue_ratio
        from marts.mart_category_performance
        order by net_revenue desc, category
        """,
    )


def get_categories(warehouse_path: Path) -> list[str]:
    """Alphabetical category names for filter widgets."""
    rows = _fetch(
        warehouse_path,
        "select category from marts.mart_category_performance order by category",
    )
    return [row["category"] for row in rows]


def get_inventory_health(warehouse_path: Path) -> list[dict[str, Any]]:
    """Product counts, stock and inventory value grouped by stock status."""
    return _fetch(
        warehouse_path,
        """
        select
            stock_status,
            count(*) as products,
            coalesce(sum(stock), 0) as total_stock,
            round(coalesce(sum(inventory_value), 0), 2) as inventory_value
        from marts.dim_products
        group by stock_status
        order by case stock_status
            when 'Healthy' then 1
            when 'Low Stock' then 2
            else 3
        end
        """,
    )


def get_basket_size_bands(warehouse_path: Path) -> list[dict[str, Any]]:
    """Basket metrics per basket-size band, in natural band order."""
    return _fetch(
        warehouse_path,
        """
        select
            basket_size_band,
            count(*) as carts,
            coalesce(sum(total_quantity), 0) as units,
            round(coalesce(sum(discounted_total), 0), 2) as net_revenue,
            round(coalesce(avg(discounted_total), 0), 2) as avg_basket_value,
            round(coalesce(avg(discount_rate), 0), 4) as avg_discount_rate
        from marts.mart_cart_summary
        group by basket_size_band
        order by case basket_size_band
            when 'Single item' then 1
            when 'Small basket (2-3)' then 2
            when 'Medium basket (4-6)' then 3
            else 4
        end
        """,
    )


def get_products(
    warehouse_path: Path,
    category: str | None = None,
    stock_status: str | None = None,
    search: str | None = None,
    limit: int = 25,
) -> list[dict[str, Any]]:
    """Filtered product performance rows ordered by net revenue."""
    where: list[str] = []
    params: list[Any] = []
    if category:
        where.append("category = ?")
        params.append(category)
    if stock_status:
        where.append("stock_status = ?")
        params.append(stock_status)
    if search and search.strip():
        where.append("(title ilike ? or coalesce(brand, '') ilike ?)")
        pattern = f"%{search.strip()}%"
        params.extend([pattern, pattern])
    where_sql = f"where {' and '.join(where)}" if where else ""
    clamped_limit = max(1, min(int(limit), MAX_PRODUCT_ROWS))
    params.append(clamped_limit)
    return _fetch(
        warehouse_path,
        f"""
        select
            product_id,
            title,
            category,
            brand,
            price,
            net_price,
            rating,
            stock,
            stock_status,
            carts_count,
            units_sold,
            gross_revenue,
            net_revenue,
            discount_amount,
            revenue_rank_overall,
            revenue_rank_in_category
        from marts.mart_product_performance
        {where_sql}
        order by net_revenue desc, product_id
        limit ?
        """,
        params,
    )


def get_scd_products(warehouse_path: Path) -> list[dict[str, Any]]:
    """All products with their recorded SCD2 version count and latest version start.

    Products with more than one version are listed first so the dashboard can default
    to a product that actually has price/stock history.
    """
    return _fetch(
        warehouse_path,
        """
        select
            product_id,
            arg_max(title, version_number) as title,
            arg_max(category, version_number) as category,
            count(*) as versions,
            max(version_number) as latest_version,
            max(valid_from) as last_changed_at
        from marts.dim_products_scd
        group by product_id
        order by versions desc, last_changed_at desc nulls last, product_id
        """,
    )


def get_product_history(warehouse_path: Path, product_id: int) -> list[dict[str, Any]]:
    """All SCD2 versions of one product, oldest version first."""
    return _fetch(
        warehouse_path,
        """
        select
            product_version_id,
            product_id,
            version_number,
            title,
            category,
            brand,
            price,
            net_price,
            discount_percentage,
            rating,
            stock,
            stock_status,
            inventory_value,
            valid_from,
            valid_to,
            is_current
        from marts.dim_products_scd
        where product_id = ?
        order by version_number
        """,
        [int(product_id)],
    )


def get_recent_product_changes(
    warehouse_path: Path,
    limit: int = 25,
) -> list[dict[str, Any]]:
    """Version-to-version price/stock changes detected by the SCD2 snapshot."""
    clamped_limit = max(1, min(int(limit), MAX_PRODUCT_ROWS))
    return _fetch(
        warehouse_path,
        """
        with versions as (
            select
                *,
                lag(price) over w as prev_price,
                lag(net_price) over w as prev_net_price,
                lag(discount_percentage) over w as prev_discount_percentage,
                lag(stock) over w as prev_stock,
                lag(stock_status) over w as prev_stock_status
            from marts.dim_products_scd
            window w as (partition by product_id order by version_number)
        )
        select
            product_id,
            title,
            category,
            version_number,
            valid_from,
            prev_price,
            price,
            round(price - prev_price, 2) as price_change,
            prev_net_price,
            net_price,
            round(net_price - prev_net_price, 2) as net_price_change,
            prev_discount_percentage,
            discount_percentage,
            round(discount_percentage - prev_discount_percentage, 2) as discount_change,
            prev_stock,
            stock,
            stock - prev_stock as stock_change,
            prev_stock_status,
            stock_status
        from versions
        where version_number > 1
        order by valid_from desc, product_id
        limit ?
        """,
        [clamped_limit],
    )
