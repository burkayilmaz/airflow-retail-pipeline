"""Load dated raw JSON snapshots into the DuckDB ``raw`` schema.

The loader is idempotent per ingestion date: rows for a date are deleted and re-inserted
inside one transaction, so Airflow retries never duplicate data.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb

from retail_pipeline.config import Settings, get_settings

logger = logging.getLogger(__name__)

RAW_SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.products_snapshots (
    ingestion_date DATE NOT NULL,
    product_id BIGINT NOT NULL,
    title VARCHAR NOT NULL,
    category VARCHAR,
    price DOUBLE,
    discount_percentage DOUBLE,
    rating DOUBLE,
    stock INTEGER,
    brand VARCHAR,
    sku VARCHAR,
    availability_status VARCHAR,
    loaded_at TIMESTAMP NOT NULL,
    PRIMARY KEY (ingestion_date, product_id)
);

CREATE TABLE IF NOT EXISTS raw.carts_snapshots (
    ingestion_date DATE NOT NULL,
    cart_id BIGINT NOT NULL,
    user_id BIGINT,
    total DOUBLE,
    discounted_total DOUBLE,
    total_products INTEGER,
    total_quantity INTEGER,
    loaded_at TIMESTAMP NOT NULL,
    PRIMARY KEY (ingestion_date, cart_id)
);

CREATE TABLE IF NOT EXISTS raw.cart_items_snapshots (
    ingestion_date DATE NOT NULL,
    cart_id BIGINT NOT NULL,
    line_number INTEGER NOT NULL,
    product_id BIGINT NOT NULL,
    title VARCHAR,
    price DOUBLE,
    quantity INTEGER,
    total DOUBLE,
    discount_percentage DOUBLE,
    discounted_total DOUBLE,
    loaded_at TIMESTAMP NOT NULL,
    PRIMARY KEY (ingestion_date, cart_id, line_number)
);
"""


class LoadError(RuntimeError):
    """Raised when a raw snapshot is missing, malformed or inconsistent."""


@dataclass(frozen=True)
class LoadResult:
    ingestion_date: str
    warehouse_path: Path
    row_counts: dict[str, int]


def connect(warehouse_path: Path) -> duckdb.DuckDBPyConnection:
    """Open (and create if needed) the DuckDB warehouse file."""
    warehouse_path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(warehouse_path))


def ensure_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(RAW_SCHEMA_SQL)


def _parse_date(value: date | str | None) -> date:
    if value is None:
        return datetime.now(UTC).date()
    if isinstance(value, str):
        return date.fromisoformat(value)
    return value


def _load_json_file(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        raise LoadError(f"Missing raw snapshot file: {path}")
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except ValueError as exc:
        raise LoadError(f"Invalid JSON in {path}: {exc}") from exc
    if not isinstance(payload, list) or not payload:
        raise LoadError(f"Raw snapshot file {path} must contain a non-empty JSON array")
    return payload


def _verify_manifest(partition_dir: Path, products: list[Any], carts: list[Any]) -> None:
    manifest_path = partition_dir / "_manifest.json"
    if not manifest_path.exists():
        raise LoadError(f"Missing raw manifest: {manifest_path}")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        expected = {
            "products": manifest["sources"]["products"]["record_count"],
            "carts": manifest["sources"]["carts"]["record_count"],
        }
    except (ValueError, KeyError, TypeError) as exc:
        raise LoadError(f"Malformed raw manifest: {manifest_path}") from exc

    actual = {"products": len(products), "carts": len(carts)}
    if expected != actual:
        raise LoadError(
            f"Manifest record counts {expected} do not match snapshot files {actual}"
        )


def load_snapshot(
    ingestion_date: date | str | None,
    settings: Settings | None = None,
    connection: duckdb.DuckDBPyConnection | None = None,
) -> LoadResult:
    """Load one dated snapshot partition into DuckDB raw snapshot tables."""
    settings = settings or get_settings()
    ingestion_date = _parse_date(ingestion_date)
    partition_dir = settings.raw_dir / f"ingestion_date={ingestion_date.isoformat()}"

    products = _load_json_file(partition_dir / "products.json")
    carts = _load_json_file(partition_dir / "carts.json")
    _verify_manifest(partition_dir, products, carts)

    loaded_at = datetime.now(UTC).replace(tzinfo=None)

    product_rows = [
        (
            ingestion_date,
            item["id"],
            item.get("title") or "",
            item.get("category"),
            item.get("price"),
            item.get("discountPercentage"),
            item.get("rating"),
            item.get("stock"),
            item.get("brand"),
            item.get("sku"),
            item.get("availabilityStatus"),
            loaded_at,
        )
        for item in products
    ]

    cart_rows = []
    cart_item_rows = []
    for cart in carts:
        cart_id = cart.get("id")
        if cart_id is None:
            raise LoadError("Cart record is missing 'id'")
        cart_items = cart.get("products")
        if not isinstance(cart_items, list):
            raise LoadError(f"Cart {cart_id} is missing a 'products' list")

        cart_rows.append(
            (
                ingestion_date,
                cart_id,
                cart.get("userId"),
                cart.get("total"),
                cart.get("discountedTotal"),
                cart.get("totalProducts", len(cart_items)),
                cart.get("totalQuantity"),
                loaded_at,
            )
        )
        for line_number, item in enumerate(cart_items, start=1):
            if item.get("id") is None:
                raise LoadError(f"Cart {cart_id} line {line_number} is missing product 'id'")
            cart_item_rows.append(
                (
                    ingestion_date,
                    cart_id,
                    line_number,
                    item["id"],
                    item.get("title"),
                    item.get("price"),
                    item.get("quantity"),
                    item.get("total"),
                    item.get("discountPercentage"),
                    item.get("discountedTotal"),
                    loaded_at,
                )
            )

    owns_connection = connection is None
    con = connection or connect(settings.warehouse_path)
    try:
        ensure_schema(con)
        con.execute("BEGIN TRANSACTION")
        try:
            for table in (
                "raw.cart_items_snapshots",
                "raw.carts_snapshots",
                "raw.products_snapshots",
            ):
                con.execute(f"DELETE FROM {table} WHERE ingestion_date = ?", [ingestion_date])

            con.executemany(
                """
                INSERT INTO raw.products_snapshots (
                    ingestion_date, product_id, title, category, price, discount_percentage,
                    rating, stock, brand, sku, availability_status, loaded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                product_rows,
            )
            con.executemany(
                """
                INSERT INTO raw.carts_snapshots (
                    ingestion_date, cart_id, user_id, total, discounted_total,
                    total_products, total_quantity, loaded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                cart_rows,
            )
            if cart_item_rows:
                con.executemany(
                    """
                    INSERT INTO raw.cart_items_snapshots (
                        ingestion_date, cart_id, line_number, product_id, title, price,
                        quantity, total, discount_percentage, discounted_total, loaded_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    cart_item_rows,
                )
            con.execute("COMMIT")
        except BaseException:
            con.execute("ROLLBACK")
            raise
    finally:
        if owns_connection:
            con.close()

    row_counts = {
        "raw.products_snapshots": len(product_rows),
        "raw.carts_snapshots": len(cart_rows),
        "raw.cart_items_snapshots": len(cart_item_rows),
    }
    logger.info("Loaded snapshot %s: %s", ingestion_date, row_counts)
    return LoadResult(
        ingestion_date=ingestion_date.isoformat(),
        warehouse_path=settings.warehouse_path,
        row_counts=row_counts,
    )
