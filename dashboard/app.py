"""Streamlit dashboard for the retail analytics marts and SCD Type 2 price history.

Run with:  .venv/bin/streamlit run dashboard/app.py   (or `make dashboard`)
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import altair as alt
import pandas as pd
import streamlit as st

from retail_pipeline.config import get_settings
from retail_pipeline.dashboard_data import (
    DashboardDataError,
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

TEAL = "#0F766E"
SLATE = "#94A3B8"
AMBER = "#F59E0B"
RED = "#DC2626"
INVENTORY_COLORS = {"Healthy": TEAL, "Low Stock": AMBER, "Out of Stock": RED}


# ---------------------------------------------------------------------------
# Formatting helpers
# ---------------------------------------------------------------------------
def _compact_money(value: float) -> str:
    value = float(value or 0.0)
    if abs(value) >= 1_000_000:
        return f"${value / 1_000_000:,.2f}M"
    if abs(value) >= 1_000:
        return f"${value / 1_000:,.1f}K"
    return f"${value:,.2f}"


def _money(value: float) -> str:
    return f"${float(value or 0.0):,.2f}"


def _fmt_timestamp(value: Any, fmt: str = "%Y-%m-%d %H:%M:%S") -> str:
    if value is None or pd.isna(value):
        return "—"
    return pd.Timestamp(value).strftime(fmt)


def _warehouse_mtime(path: Path) -> float:
    try:
        return path.stat().st_mtime
    except OSError:
        return 0.0


# ---------------------------------------------------------------------------
# Cached data loaders (mtime is part of the cache key so new pipelines refresh)
# ---------------------------------------------------------------------------
@st.cache_data(show_spinner=False)
def load_overview(warehouse_path: str, mtime: float) -> dict[str, Any]:
    del mtime
    return get_overview_metrics(Path(warehouse_path))


@st.cache_data(show_spinner=False)
def load_categories(warehouse_path: str, mtime: float) -> list[str]:
    del mtime
    return get_categories(Path(warehouse_path))


@st.cache_data(show_spinner=False)
def load_category_performance(warehouse_path: str, mtime: float) -> list[dict[str, Any]]:
    del mtime
    return get_category_performance(Path(warehouse_path))


@st.cache_data(show_spinner=False)
def load_inventory_health(warehouse_path: str, mtime: float) -> list[dict[str, Any]]:
    del mtime
    return get_inventory_health(Path(warehouse_path))


@st.cache_data(show_spinner=False)
def load_basket_bands(warehouse_path: str, mtime: float) -> list[dict[str, Any]]:
    del mtime
    return get_basket_size_bands(Path(warehouse_path))


@st.cache_data(show_spinner=False)
def load_products(
    warehouse_path: str,
    mtime: float,
    category: str | None,
    stock_status: str | None,
    search: str | None,
    limit: int,
) -> list[dict[str, Any]]:
    del mtime
    return get_products(
        Path(warehouse_path),
        category=category,
        stock_status=stock_status,
        search=search,
        limit=limit,
    )


@st.cache_data(show_spinner=False)
def load_scd_products(warehouse_path: str, mtime: float) -> list[dict[str, Any]]:
    del mtime
    return get_scd_products(Path(warehouse_path))


@st.cache_data(show_spinner=False)
def load_product_history(
    warehouse_path: str, mtime: float, product_id: int
) -> list[dict[str, Any]]:
    del mtime
    return get_product_history(Path(warehouse_path), product_id)


@st.cache_data(show_spinner=False)
def load_recent_changes(warehouse_path: str, mtime: float, limit: int = 25) -> list[dict[str, Any]]:
    del mtime
    return get_recent_product_changes(Path(warehouse_path), limit=limit)


# ---------------------------------------------------------------------------
# Charts
# ---------------------------------------------------------------------------
def category_bar_chart(categories: list[dict[str, Any]]) -> alt.Chart:
    df = pd.DataFrame(categories)
    order = df["category"].tolist()
    return (
        alt.Chart(df)
        .mark_bar(color=TEAL, cornerRadiusEnd=4)
        .encode(
            x=alt.X(
                "net_revenue:Q",
                title="Net revenue ($)",
                axis=alt.Axis(format="~s"),
            ),
            y=alt.Y(
                "category:N",
                sort=order,
                title=None,
                axis=alt.Axis(labelOverlap=False, labelLimit=220, labelFontSize=11),
            ),
            tooltip=[
                alt.Tooltip("category:N", title="Category"),
                alt.Tooltip("net_revenue:Q", title="Net revenue", format="$,.2f"),
                alt.Tooltip("gross_revenue:Q", title="Gross revenue", format="$,.2f"),
                alt.Tooltip("discount_rate:Q", title="Discount rate", format=".1%"),
                alt.Tooltip("units_sold:Q", title="Units sold", format=","),
            ],
        )
        .properties(height=max(260, 27 * len(df)))
    )


def inventory_donut_chart(rows: list[dict[str, Any]]) -> alt.Chart:
    df = pd.DataFrame(rows)
    domain = [status for status in INVENTORY_COLORS if status in set(df["stock_status"])]
    return (
        alt.Chart(df)
        .mark_arc(innerRadius=62, outerRadius=98)
        .encode(
            theta=alt.Theta("products:Q", title="Products"),
            color=alt.Color(
                "stock_status:N",
                title=None,
                scale=alt.Scale(
                    domain=domain,
                    range=[INVENTORY_COLORS[status] for status in domain],
                ),
                legend=alt.Legend(orient="bottom"),
            ),
            tooltip=[
                alt.Tooltip("stock_status:N", title="Stock status"),
                alt.Tooltip("products:Q", title="Products", format=","),
                alt.Tooltip("total_stock:Q", title="Units in stock", format=","),
                alt.Tooltip("inventory_value:Q", title="Inventory value", format="$,.2f"),
            ],
        )
        .properties(height=225)
    )


def price_history_chart(history: list[dict[str, Any]]) -> alt.Chart:
    df = pd.DataFrame(history)
    long_df = df.melt(
        id_vars=["version_number", "valid_from", "valid_to", "stock", "stock_status"],
        value_vars=["price", "net_price"],
        var_name="series",
        value_name="price_value",
    )
    long_df["series"] = long_df["series"].map(
        {"price": "List price", "net_price": "Net price"}
    )
    long_df["valid_from_label"] = pd.to_datetime(long_df["valid_from"]).dt.strftime(
        "%Y-%m-%d %H:%M"
    )
    long_df["valid_to_label"] = (
        pd.to_datetime(long_df["valid_to"]).dt.strftime("%Y-%m-%d %H:%M").fillna("Active")
    )
    return (
        alt.Chart(long_df)
        .mark_line(point=alt.OverlayMarkDef(size=100, filled=True), strokeWidth=2.5)
        .encode(
            x=alt.X(
                "version_number:O",
                title="SCD2 version (oldest → newest)",
            ),
            y=alt.Y(
                "price_value:Q",
                title="Price ($)",
                scale=alt.Scale(zero=False),
            ),
            color=alt.Color(
                "series:N",
                title=None,
                scale=alt.Scale(domain=["List price", "Net price"], range=[SLATE, TEAL]),
                legend=alt.Legend(orient="top"),
            ),
            tooltip=[
                alt.Tooltip("version_number:Q", title="Version"),
                alt.Tooltip("valid_from_label:N", title="Valid from"),
                alt.Tooltip("valid_to_label:N", title="Valid to"),
                alt.Tooltip("series:N", title="Series"),
                alt.Tooltip("price_value:Q", title="Price", format="$,.2f"),
                alt.Tooltip("stock:Q", title="Stock", format=","),
                alt.Tooltip("stock_status:N", title="Stock status"),
            ],
        )
        .properties(height=300)
    )


# ---------------------------------------------------------------------------
# Tabs
# ---------------------------------------------------------------------------
def render_overview(
    overview: dict[str, Any],
    categories: list[dict[str, Any]],
    inventory: list[dict[str, Any]],
    baskets: list[dict[str, Any]],
) -> None:
    cols = st.columns(4)
    with cols[0]:
        st.metric("Net revenue", _compact_money(overview["net_revenue"]), border=True)
    with cols[1]:
        st.metric("Gross revenue", _compact_money(overview["gross_revenue"]), border=True)
    with cols[2]:
        st.metric("Discounts", _compact_money(overview["discount_amount"]), border=True)
    with cols[3]:
        st.metric("Units sold", f"{int(overview['units_sold']):,}", border=True)
    st.caption(
        f"Discounts **{overview['discount_rate']:.1%}** of gross · "
        f"Avg basket **{_money(overview['avg_basket_value'])}** · "
        f"**{int(overview['products']):,}** products · "
        f"**{int(overview['carts']):,}** carts · "
        f"**{int(overview['low_stock_products'])}** low stock · "
        f"**{int(overview['out_of_stock_products'])}** out of stock"
    )

    top_categories = categories[:12]
    left, right = st.columns([1.35, 1], gap="large")
    with left:
        st.subheader("Net revenue by category")
        st.caption(
            f"Top {len(top_categories)} of {len(categories)} categories · "
            "hover for gross revenue, discount rate and units"
        )
        st.altair_chart(category_bar_chart(top_categories), width="stretch")
    with right:
        st.subheader("Inventory health")
        st.altair_chart(inventory_donut_chart(inventory), width="stretch")
        st.caption(
            " · ".join(
                f"**{row['products']}** {row['stock_status'].lower()}" for row in inventory
            )
            + f" · inventory value {_compact_money(sum(r['inventory_value'] for r in inventory))}"
        )

        st.subheader("Basket size bands")
        band_labels = {
            "Single item": "Single item",
            "Small basket (2-3)": "Small (2-3)",
            "Medium basket (4-6)": "Medium (4-6)",
            "Large basket (7+)": "Large (7+)",
        }
        basket_df = pd.DataFrame(
            [
                {
                    "Basket band": band_labels.get(
                        row["basket_size_band"], row["basket_size_band"]
                    ),
                    "Carts": int(row["carts"]),
                    "Net revenue": float(row["net_revenue"]),
                    "Avg discount %": float(row["avg_discount_rate"]) * 100,
                }
                for row in baskets
            ]
        )
        st.dataframe(
            basket_df,
            hide_index=True,
            width="stretch",
            height=38 + 35 * len(basket_df),
            column_config={
                "Basket band": st.column_config.TextColumn("Basket band"),
                "Carts": st.column_config.NumberColumn("Carts", format="%d"),
                "Net revenue": st.column_config.NumberColumn("Net revenue", format="dollar"),
                "Avg discount %": st.column_config.NumberColumn(
                    "Avg discount", format="%.1f%%"
                ),
            },
        )


def render_categories(
    warehouse_path: str,
    mtime: float,
    categories: list[dict[str, Any]],
) -> None:
    st.subheader("Category performance")
    st.caption(
        "One row per category from `marts.mart_category_performance`, sorted by net revenue. "
        "Discount rate is discount amount ÷ gross revenue; inventory/revenue ratio shows how "
        "much stock value backs each dollar of net revenue."
    )
    df = pd.DataFrame(categories)
    display = pd.DataFrame(
        {
            "Category": df["category"],
            "Products": df["products_in_catalog"].astype(int),
            "Carts": df["carts_with_category"].astype(int),
            "Units sold": df["units_sold"].astype(int),
            "Gross revenue": df["gross_revenue"].astype(float),
            "Net revenue": df["net_revenue"].astype(float),
            "Discount $": df["discount_amount"].astype(float),
            "Discount %": df["discount_rate"].astype(float) * 100,
            "Avg price": df["avg_selling_price"].astype(float),
            "Avg rating": df["avg_rating"].astype(float),
            "Units in stock": df["total_stock"].astype(int),
            "Inventory value": df["inventory_value"].astype(float),
            "Inventory / revenue": df["inventory_to_revenue_ratio"].astype(float),
        }
    )
    st.dataframe(
        display,
        hide_index=True,
        width="stretch",
        height=min(620, 42 + 35 * len(display)),
        column_config={
            "Carts": st.column_config.NumberColumn("Carts", format="%d"),
            "Units sold": st.column_config.NumberColumn("Units sold", format="%d"),
            "Gross revenue": st.column_config.NumberColumn("Gross revenue", format="dollar"),
            "Net revenue": st.column_config.NumberColumn("Net revenue", format="dollar"),
            "Discount $": st.column_config.NumberColumn("Discount $", format="dollar"),
            "Discount %": st.column_config.NumberColumn("Discount %", format="%.1f%%"),
            "Avg price": st.column_config.NumberColumn("Avg price", format="dollar"),
            "Avg rating": st.column_config.NumberColumn("Avg rating", format="%.2f"),
            "Units in stock": st.column_config.NumberColumn("Units in stock", format="%d"),
            "Inventory value": st.column_config.NumberColumn(
                "Inventory value", format="dollar"
            ),
            "Inventory / revenue": st.column_config.NumberColumn(
                "Inventory / revenue", format="%.2f"
            ),
        },
    )

    st.write("")
    st.subheader("Category drill-down")
    category_names = df["category"].tolist()
    selected = st.selectbox("Category", category_names, key="category_drilldown")
    row = next(item for item in categories if item["category"] == selected)

    metric_cols = st.columns(4)
    metric_cols[0].metric("Net revenue", _compact_money(row["net_revenue"]), border=True)
    metric_cols[1].metric("Units sold", f"{int(row['units_sold']):,}", border=True)
    metric_cols[2].metric("Discount rate", f"{row['discount_rate']:.1%}", border=True)
    metric_cols[3].metric(
        "Inventory / revenue",
        f"{row['inventory_to_revenue_ratio']:.2f}",
        border=True,
    )

    products = load_products(
        warehouse_path, mtime, category=selected, stock_status=None, search=None, limit=10
    )
    product_df = pd.DataFrame(
        [
            {
                "Rank in category": int(item["revenue_rank_in_category"]),
                "Product": item["title"],
                "Brand": item["brand"] or "Unknown",
                "Units": int(item["units_sold"]),
                "Net revenue": float(item["net_revenue"]),
                "Discount $": float(item["discount_amount"]),
                "Price": float(item["price"]),
                "Net price": float(item["net_price"]),
                "Stock": int(item["stock"]),
                "Stock status": item["stock_status"],
            }
            for item in products
        ]
    )
    st.markdown(f"**Top {len(product_df)} products in `{selected}` by net revenue**")
    st.dataframe(
        product_df,
        hide_index=True,
        width="stretch",
        column_config={
            "Rank in category": st.column_config.NumberColumn("Rank", format="%d"),
            "Units": st.column_config.NumberColumn("Units", format="%d"),
            "Net revenue": st.column_config.NumberColumn("Net revenue", format="dollar"),
            "Discount $": st.column_config.NumberColumn("Discount $", format="dollar"),
            "Price": st.column_config.NumberColumn("Price", format="dollar"),
            "Net price": st.column_config.NumberColumn("Net price", format="dollar"),
            "Stock": st.column_config.NumberColumn("Stock", format="%d"),
        },
    )


def render_products(warehouse_path: str, mtime: float, category_names: list[str]) -> None:
    st.subheader("Product explorer")
    st.caption(
        "Search or filter `marts.mart_product_performance`. Results are ordered by net revenue."
    )
    filter_cols = st.columns([1.2, 1, 1.6, 0.8])
    with filter_cols[0]:
        category_choice = st.selectbox(
            "Category", ["All categories", *category_names], key="products_category"
        )
    with filter_cols[1]:
        status_choice = st.selectbox(
            "Stock status",
            ["All statuses", "Healthy", "Low Stock", "Out of Stock"],
            key="products_status",
        )
    with filter_cols[2]:
        search = st.text_input(
            "Search title or brand",
            placeholder="e.g. watch, Essence",
            key="products_search",
        )
    with filter_cols[3]:
        limit = st.selectbox("Max rows", [10, 25, 50, 100], index=1, key="products_rows")

    products = load_products(
        warehouse_path,
        mtime,
        category=None if category_choice == "All categories" else category_choice,
        stock_status=None if status_choice == "All statuses" else status_choice,
        search=search or None,
        limit=int(limit),
    )
    if not products:
        st.info("No products match the current filters.")
        return

    st.caption(f"Showing {len(products)} product(s).")
    product_df = pd.DataFrame(
        [
            {
                "Rank": int(item["revenue_rank_overall"]),
                "Product": item["title"],
                "Category": item["category"],
                "Brand": item["brand"] or "Unknown",
                "Price": float(item["price"]),
                "Net price": float(item["net_price"]),
                "Units": int(item["units_sold"]),
                "Net revenue": float(item["net_revenue"]),
                "Gross revenue": float(item["gross_revenue"]),
                "Discount $": float(item["discount_amount"]),
                "Stock": int(item["stock"]),
                "Stock status": item["stock_status"],
                "Rating": float(item["rating"] or 0),
            }
            for item in products
        ]
    )
    st.dataframe(
        product_df,
        hide_index=True,
        width="stretch",
        height=min(580, 42 + 35 * len(product_df)),
        column_config={
            "Rank": st.column_config.NumberColumn("Rank", format="%d"),
            "Price": st.column_config.NumberColumn("Price", format="dollar"),
            "Net price": st.column_config.NumberColumn("Net price", format="dollar"),
            "Units": st.column_config.NumberColumn("Units", format="%d"),
            "Net revenue": st.column_config.NumberColumn("Net revenue", format="dollar"),
            "Gross revenue": st.column_config.NumberColumn("Gross revenue", format="dollar"),
            "Discount $": st.column_config.NumberColumn("Discount $", format="dollar"),
            "Stock": st.column_config.NumberColumn("Stock", format="%d"),
            "Rating": st.column_config.NumberColumn("Rating", format="%.2f"),
        },
    )


def render_price_history(warehouse_path: str, mtime: float) -> None:
    st.subheader("SCD Type 2 product price history")
    st.caption(
        "`marts.dim_products_scd` is built from the dbt snapshot (`check` strategy). A new "
        "version is recorded only when a tracked attribute such as price or stock changes; "
        "`valid_from` / `valid_to` bound each version and `is_current` marks the active row."
    )
    scd_products = load_scd_products(warehouse_path, mtime)
    if not scd_products:
        st.info("No SCD2 history found yet. Run `make run` to build the marts.")
        return

    lookup = {int(row["product_id"]): row for row in scd_products}
    options = list(lookup)

    def _product_label(product_id: int) -> str:
        item = lookup[product_id]
        versions = int(item["versions"])
        version_label = "1 version" if versions == 1 else f"{versions} versions"
        return f"{item['title']} · {item['category']} · {version_label}"

    product_id = st.selectbox(
        "Product",
        options,
        format_func=_product_label,
        key="scd_product",
    )
    history = load_product_history(warehouse_path, mtime, product_id)
    current = next((row for row in history if row["is_current"]), history[-1])

    metric_cols = st.columns(4)
    metric_cols[0].metric("Current net price", _money(current["net_price"]), border=True)
    metric_cols[0].caption(
        f"List {_money(current['price'])} · {float(current['discount_percentage'] or 0):.1f}% off"
    )
    metric_cols[1].metric("Stock", f"{int(current['stock']):,} units", border=True)
    metric_cols[1].caption(current["stock_status"])
    metric_cols[2].metric("Versions recorded", f"{len(history)}", border=True)
    metric_cols[2].caption("SCD2 versions in history")
    metric_cols[3].metric(
        "Current version since",
        _fmt_timestamp(current["valid_from"], "%Y-%m-%d"),
        border=True,
    )
    metric_cols[3].caption(f"dbt run at {_fmt_timestamp(current['valid_from'], '%H:%M:%S')}")

    st.write("")
    st.markdown("**Price per version (list vs net)**")
    st.altair_chart(price_history_chart(history), width="stretch")
    if len(history) == 1:
        st.caption(
            "Only one version recorded so far — the next time a tracked attribute changes "
            "on a later snapshot, a second version will appear here."
        )

    st.markdown("**Version history**")
    version_df = pd.DataFrame(
        [
            {
                "Version": int(row["version_number"]),
                "Valid from": _fmt_timestamp(row["valid_from"]),
                "Valid to": "Active" if row["is_current"] else _fmt_timestamp(row["valid_to"]),
                "List price": float(row["price"]),
                "Net price": float(row["net_price"]),
                "Discount %": float(row["discount_percentage"] or 0),
                "Stock": int(row["stock"]),
                "Stock status": row["stock_status"],
                "Current": "Yes" if row["is_current"] else "No",
            }
            for row in history
        ]
    )
    st.dataframe(
        version_df,
        hide_index=True,
        width="stretch",
        height=min(310, 42 + 35 * len(version_df)),
        column_config={
            "Version": st.column_config.NumberColumn("Version", format="%d"),
            "List price": st.column_config.NumberColumn("List price", format="dollar"),
            "Net price": st.column_config.NumberColumn("Net price", format="dollar"),
            "Discount %": st.column_config.NumberColumn("Discount %", format="%.1f%%"),
            "Stock": st.column_config.NumberColumn("Stock", format="%d"),
        },
    )

    st.write("")
    st.subheader("Detected changes across all products")
    changes = load_recent_changes(warehouse_path, mtime, limit=25)
    if not changes:
        st.info(
            "No price or stock changes detected across the loaded snapshots yet. Load another "
            "day's snapshot with `make run` — any tracked attribute change will create a new "
            "version and show up here."
        )
        return

    changes_df = pd.DataFrame(
        [
            {
                "Product": row["title"],
                "Category": row["category"],
                "Version": int(row["version_number"]),
                "Changed at": _fmt_timestamp(row["valid_from"]),
                "List price": f"${float(row['prev_price']):,.2f} → ${float(row['price']):,.2f}",
                "Net price": (
                    f"${float(row['prev_net_price']):,.2f} → ${float(row['net_price']):,.2f}"
                ),
                "Discount": (
                    f"{float(row['prev_discount_percentage'] or 0):.1f}% → "
                    f"{float(row['discount_percentage'] or 0):.1f}%"
                ),
                "Stock": f"{int(row['prev_stock']):,} → {int(row['stock']):,}",
                "Stock status": f"{row['prev_stock_status']} → {row['stock_status']}",
            }
            for row in changes
        ]
    )
    st.dataframe(
        changes_df,
        hide_index=True,
        width="stretch",
        height=min(420, 42 + 35 * len(changes_df)),
        column_config={
            "Version": st.column_config.NumberColumn("Version", format="%d"),
        },
    )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def main() -> None:
    st.set_page_config(
        page_title="Retail Analytics Dashboard",
        page_icon="🛒",
        layout="wide",
        initial_sidebar_state="collapsed",
    )
    st.markdown(
        """
        <style>
            [data-testid="stMainBlockContainer"] {
                padding-top: 2.5rem;
                padding-left: 2rem;
                padding-right: 2rem;
            }
            [data-testid="stMainBlockContainer"] h1 {
                font-size: 2.1rem;
                padding-bottom: 0.25rem;
            }
            [data-testid="stMainBlockContainer"] h3 {
                padding-top: 0.25rem;
                padding-bottom: 0.25rem;
            }
        </style>
        """,
        unsafe_allow_html=True,
    )
    st.title("Retail Analytics Dashboard")
    st.caption(
        "KPIs, category and product performance and SCD Type 2 price history — "
        "served read-only from the DuckDB warehouse built by Airflow + dbt."
    )

    warehouse_path = get_settings().warehouse_path
    if not warehouse_path.exists():
        st.error(f"Warehouse not found at `{warehouse_path}`.")
        st.info("Build it first with `make run` (extract → load → dbt build), then reload.")
        st.stop()

    path_str = str(warehouse_path)
    mtime = _warehouse_mtime(warehouse_path)
    try:
        overview = load_overview(path_str, mtime)
        category_names = load_categories(path_str, mtime)
        categories = load_category_performance(path_str, mtime)
        inventory = load_inventory_health(path_str, mtime)
        baskets = load_basket_bands(path_str, mtime)
    except DashboardDataError as exc:
        st.error(str(exc))
        st.stop()

    with st.sidebar:
        st.header("Retail Analytics")
        st.caption("DuckDB marts + SCD Type 2 product history")
        st.divider()
        st.markdown(f"**Latest snapshot:** `{overview['latest_snapshot_date'] or 'n/a'}`")
        st.markdown(f"**Snapshot days loaded:** {int(overview['snapshot_days'])}")
        st.markdown(f"**SCD2 versions:** {int(overview['scd_versions']):,}")
        st.markdown(
            f"**Products with history:** {int(overview['products_with_history']):,}"
        )
        st.divider()
        if st.button("Refresh data", width="stretch", icon="🔄"):
            st.cache_data.clear()
            st.rerun()
        st.caption(f"Warehouse: `{warehouse_path}`")
        st.caption(
            "Run `make run` to extract a new snapshot, load DuckDB and rebuild the dbt models."
        )

    tab_overview, tab_categories, tab_products, tab_history = st.tabs(
        ["Overview", "Categories", "Products", "Price history (SCD2)"]
    )
    with tab_overview:
        render_overview(overview, categories, inventory, baskets)
    with tab_categories:
        render_categories(path_str, mtime, categories)
    with tab_products:
        render_products(path_str, mtime, category_names)
    with tab_history:
        render_price_history(path_str, mtime)


main()
