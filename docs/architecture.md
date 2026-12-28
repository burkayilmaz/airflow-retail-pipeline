# Architecture & Design Notes

## End-to-end flow

1. **Extract** (`retail_pipeline.extract`)
   - Calls `/products?limit=0` and `/carts?limit=0` on the configured API base URL.
   - Uses a `requests.Session` with `urllib3.Retry` (3 retries, backoff, retry on
     429/5xx) and a 30s default timeout.
   - Validates status code, JSON decoding, envelope key (`products` / `carts`), non-empty
     list and presence of `id` on every record **before writing any file**.
   - Writes `products.json`, `carts.json` and `_manifest.json` into
     `data/raw/ingestion_date=YYYY-MM-DD/` using temp-file + atomic rename.
   - Re-running the same date replaces the partition; different dates append new partitions.

2. **Load** (`retail_pipeline.load`)
   - Reads the snapshot partition and verifies the manifest record counts against the files.
   - Creates the DuckDB database, `raw` schema and three snapshot tables if missing.
   - Deletes rows for the ingestion date from all three tables and inserts the snapshot inside
     one transaction (`BEGIN` / `COMMIT`, rollback on any error).
   - Raw tables keep `ingestion_date` and `loaded_at` on every row.

3. **Transform** (`dbt/retail_analytics`)
   - Sources point at `raw.products_snapshots`, `raw.carts_snapshots`,
     `raw.cart_items_snapshots`.
   - Staging views deduplicate to the latest snapshot per entity and apply light cleaning.
   - Marts join catalog + sales data and expose tested dimensions, a fact table and three
     analytics marts.
   - A dbt snapshot (`snapshots/products_snapshot.sql`, check strategy) tracks product
     price/stock/catalog changes as SCD Type 2; `marts.dim_products_scd` exposes the versioned
     dimension. `dbt build` runs staging -> snapshot -> marts -> tests in dependency order,
     so the snapshot is refreshed on every pipeline/Airflow run with no extra task.
   - dbt runs with an isolated `--target-path` / `--log-path` under the data directory so the
     mounted `dbt/` folder in Docker can stay read-only.

4. **Orchestrate** (`dags/retail_pipeline.py`)
   - DAG `retail_analytics_pipeline`, schedule `@daily`, `catchup=False`, `max_active_runs=1`.
   - Task chain: `start -> extract_snapshot -> load_duckdb -> dbt_build -> end`.
   - Default args: 2 retries, 2-minute retry delay. `ds` (logical date) is passed to extract
     and load so backfills and retries target the same partition.
   - Each Python task returns a small summary dict (record/row counts) stored in XCom for
     observability in the Airflow UI.
   - `on_failure_callback=notify_failure` (`retail_pipeline.notifications`): after retries are
     exhausted, builds a compact failure summary (DAG, task, run, logical date, attempt, error,
     log URL) and fans out to every configured channel — Slack incoming webhook and/or SMTP
     email. With no `RETAIL_ALERT_*` settings the callback is a no-op.

5. **Cloud handoff** (`retail_pipeline.cloud_export` + `dbt/retail_analytics/profiles.yml`)
   - `retail-pipeline export-raw` copies `raw.products_snapshots`, `raw.carts_snapshots` and
     `raw.cart_items_snapshots` to `data/export/raw/*.parquet` via DuckDB `COPY`. With
     `--s3-uri` (or `RETAIL_S3_URI`) it uploads them to `s3://bucket/prefix/raw/*.parquet`;
     boto3 is imported lazily and lives in the optional `.[cloud]` extra.
   - `cloud/load_bigquery.sh` creates the `raw`, `staging`, `marts`, `snapshots` and target
     datasets and loads the Parquet files with `bq load --autodetect --replace`.
     `cloud/snowflake_bootstrap.sql` creates the `RETAIL` database, schemas, S3 stage and raw
     tables and loads them with `COPY INTO ... MATCH_BY_COLUMN_NAME`.
   - The same dbt models then build with `DBT_TARGET=bigquery` or `DBT_TARGET=snowflake`.
     `profiles.yml` declares `dev`, `bigquery` and `snowflake` targets; the custom schema macro
     keeps `staging` / `marts` / `snapshots` names identical across warehouses.

6. **Serve** (`dashboard/app.py` + `retail_pipeline.dashboard_data`)
   - Streamlit app with four tabs: Overview, Categories, Products and Price history (SCD2).
   - Every query opens a short-lived **read-only** DuckDB connection (`connect_read_only`), so
     the Streamlit process never holds DuckDB's write lock; `dashboard_data` raises a
     user-facing `DashboardDataError` when the warehouse is missing or empty.
   - Streamlit caches query results keyed by warehouse path + file mtime, so new pipeline runs
     show up on reload (or via the sidebar **Refresh data** button).
   - Reads `RETAIL_WAREHOUSE_PATH` (default `<data_dir>/warehouse/retail.duckdb`). The optional
     Docker Compose `dashboard` profile runs the same app on port `8501` and mounts the
     `retail_data` volume read-only at `/data`.

## Warehouse schemas

### `raw` (loader-owned)

| Table | Key | Notable columns |
|---|---|---|
| `raw.products_snapshots` | `(ingestion_date, product_id)` | `title`, `category`, `price`, `discount_percentage`, `rating`, `stock`, `brand`, `sku`, `availability_status`, `loaded_at` |
| `raw.carts_snapshots` | `(ingestion_date, cart_id)` | `user_id`, `total`, `discounted_total`, `total_products`, `total_quantity`, `loaded_at` |
| `raw.cart_items_snapshots` | `(ingestion_date, cart_id, line_number)` | `product_id`, `title`, `price`, `quantity`, `total`, `discount_percentage`, `discounted_total`, `loaded_at` |

### `staging` (dbt views)

- `stg_products` — latest snapshot per `product_id`; trims strings, defaults missing category
  to `unknown`, computes `net_price`, `inventory_value`, `stock_status`
  (`Out of Stock` / `Low Stock` < 20 / `Healthy`).
- `stg_carts` — latest snapshot per `cart_id`; computes `discount_amount`.
- `stg_cart_items` — latest snapshot per `(cart_id, line_number)` with `discounted_total`
  defaulted to `line_total` when null.

### `snapshots` (dbt snapshot)

- `products_snapshot` — dbt snapshot of `stg_products` using `strategy='check'` with
  `unique_key='product_id'` and tracked columns `title`, `category`, `brand`, `sku`,
  `price`, `discount_percentage`, `rating`, `stock`, `availability_status` (plus derived
  `net_price`, `stock_status`, `inventory_value` carried along). dbt adds
  `dbt_scd_id`, `dbt_updated_at`, `dbt_valid_from` and `dbt_valid_to`.
- First snapshot run inserts version 1 for every product. Later runs insert a new version
  (closing the previous one with `dbt_valid_to`) **only** when a tracked attribute differs
  from the active row. Re-running with unchanged data is a no-op.
- Validity timestamps are dbt run timestamps (when the change was observed), not the raw
  `ingestion_date`.

### `marts` (dbt tables)

| Model | Grain | Key metrics |
|---|---|---|
| `dim_products` | product | price, net price, rating, stock, stock status, inventory value |
| `dim_products_scd` | product version | SCD Type 2 history: `product_version_id` (surrogate), attributes, `valid_from`, `valid_to`, `is_current`, `version_number` |
| `fct_cart_items` | cart line | unit price, quantity, gross/net line totals, discount amount, category |
| `mart_product_performance` | product | carts, units sold, gross/net revenue, discount, overall & in-category rank |
| `mart_category_performance` | category | products in catalog, units, carts, gross/net revenue, discount rate, avg selling price, avg rating, stock, inventory value, inventory-to-revenue ratio |
| `mart_cart_summary` | cart | totals, discount rate, avg unit price, basket-size band |

`dim_products_scd` keeps `dim_products` as the simple current-state dimension used by the
marts, while the SCD table answers price/stock history questions and is validated against
`dim_products` on every `dbt build`.

## Data quality

**Generic tests (43 in `schema.yml` files, part of 49 total dbt tests):** uniqueness and
non-null keys, non-null core measures, accepted values for `stock_status` and
`basket_size_band`, plus SCD2 key/validity/version non-null checks and surrogate-key
uniqueness.

**Singular tests:**

| Test | Catches |
|---|---|
| `assert_cart_item_grain_unique` | duplicate rows on `(cart_id, line_number)` in the fact table |
| `assert_category_revenue_reconciles` | category mart gross revenue drifting from the fact table sum |
| `assert_discounted_not_above_gross` | discounted line totals exceeding their gross line total |
| `assert_scd_single_current_version` | a product with zero or multiple `is_current` rows in `dim_products_scd` |
| `assert_scd_validity_periods` | overlapping/gapped validity periods, `valid_to <= valid_from`, or mislabeled current rows |
| `assert_scd_current_matches_dim_products` | current SCD2 row drifting from the latest-state `dim_products` row |

`dbt build` runs models and tests in dependency order, so downstream marts are not built if an
upstream test fails. The Airflow `dbt_build` task fails and retries automatically in that case.

## Failure handling

| Failure | Behaviour |
|---|---|
| API timeout / connection error | Retried by the HTTP adapter; wrapped as `ExtractError`, no files written |
| Non-200 status or malformed JSON | `ExtractError` before any write; Airflow retries the task |
| Partial endpoint failure | All endpoints are fetched and validated before writing any file |
| Process crash mid-write | Atomic rename prevents truncated JSON files; temp file is cleaned up |
| Manifest/file mismatch | Loader raises `LoadError`; Airflow retries or surfaces failure |
| Constraint error during load | Transaction rolls back; previous rows for the date remain intact |
| Failing dbt test | `dbt build` exits non-zero; task fails and triggers retries |
| Task failure after retries | `on_failure_callback` sends Slack and/or email when configured; unconfigured → Airflow logs only |
| Alert delivery failure | Warning logged; callback never raises, the other channel is still attempted, and the task failure is recorded normally |
| Repeated `dbt build` on unchanged data | Snapshot detects no tracked changes → no new SCD versions; marts rebuild deterministically |

## Configuration

| Variable | Default | Used by |
|---|---|---|
| `RETAIL_DATA_DIR` | `./data` | extractor, loader, dbt runner |
| `RETAIL_WAREHOUSE_PATH` | `<data_dir>/warehouse/retail.duckdb` | loader, dbt profile, dashboard |
| `RETAIL_API_BASE_URL` | `https://dummyjson.com` | extractor |
| `RETAIL_REQUEST_TIMEOUT` | `30` | extractor |
| `RETAIL_DBT_PROJECT_DIR` | `<repo>/dbt/retail_analytics` | dbt runner |
| `DBT_PROFILES_DIR` | `./dbt/retail_analytics` | dbt |
| `DBT_TARGET` | `dev` | dbt |
| `RETAIL_ALERT_WEBHOOK_URL` | unset | Slack incoming webhook for failure alerts (callback) |
| `RETAIL_ALERT_EMAIL_TO` | unset | Comma-separated recipients for email alerts |
| `RETAIL_ALERT_EMAIL_FROM` | unset | Sender address for email alerts |
| `RETAIL_ALERT_SMTP_HOST` / `RETAIL_ALERT_SMTP_PORT` | unset / `587` | SMTP server for email alerts |
| `RETAIL_ALERT_SMTP_USER` / `RETAIL_ALERT_SMTP_PASSWORD` | unset | Optional SMTP login |
| `RETAIL_ALERT_SMTP_STARTTLS` | `true` | Upgrade the SMTP connection with STARTTLS |
| `RETAIL_S3_URI` | unset | Default upload target for `export-raw` when `--s3-uri` is omitted |
| `RETAIL_BQ_PROJECT` / `RETAIL_BQ_DATASET` | required / `retail_analytics` | dbt BigQuery target + `load_bigquery.sh` |
| `RETAIL_BQ_KEYFILE` / `RETAIL_BQ_LOCATION` | required / `US` | BigQuery service-account keyfile and dataset location |
| `RETAIL_SNOWFLAKE_ACCOUNT` / `_USER` / `_PASSWORD` / `_ROLE` | required | dbt Snowflake target credentials |
| `RETAIL_SNOWFLAKE_DATABASE` / `_WAREHOUSE` / `_SCHEMA` | required / required / `PUBLIC` | Snowflake target database, warehouse and default schema (`.env.example` shows `RETAIL` / `RETAIL_WH`) |
| `AIRFLOW_SECRET_KEY` | `change-me-in-production` | Docker Compose webserver |
| `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD` | `admin` / `admin` | Docker Compose init user |

## Operational notes

- **Backfills:** run `retail-pipeline run --date YYYY-MM-DD` locally, or clear/trigger a DAG run
  with the desired logical date in Airflow. Loads are idempotent for a given date. SCD2
  versions are created when a `dbt build` observes a tracked product change in the latest
  snapshot, so loading older dates after newer ones changes raw history but does not rewrite
  already-observed SCD periods.
- **SCD2 history query:** `select valid_from, valid_to, price, stock, stock_status from
  marts.dim_products_scd where product_id = 1 order by version_number;` shows every version
  with `valid_to` null on the current row. The dashboard's **Price history (SCD2)** tab renders
  the same history as a price timeline, a version table and a before/after change log.
- **Dashboard read-only access:** connection strings are opened read-only per query and
  short-lived, so DuckDB's single-writer lock is never held by the Streamlit process. Run
  `make dashboard` after at least one `make run` (or point `RETAIL_WAREHOUSE_PATH` at another
  completed warehouse file). With Docker Compose, `make dashboard-up` starts just the dashboard
  container against the Airflow `retail_data` volume, and `make up-all` starts the full stack
  including the `dashboard` profile.
- **Failure alert testing:** trigger a failed DAG run with `RETAIL_ALERT_WEBHOOK_URL` set to a
  Slack webhook (or configure SMTP variables) in `.env`; with no alert variables the callback
  silently does nothing. Alerts are sent only after a task's retries are exhausted.
- **Cloud handoff:** the cloud path is a manual handoff rather than a continuous sync:
  after new local snapshots are loaded, run `retail-pipeline export-raw --s3-uri ...`, load
  the Parquet files with `cloud/load_bigquery.sh` or the Snowflake `COPY INTO` statements, and
  run `DBT_TARGET=bigquery|snowflake retail-pipeline dbt build`. Cloud adapters (`dbt-bigquery`,
  `dbt-snowflake`) and boto3 are optional extras; the default local install and CI never need
  cloud credentials.
- **Airflow timezone:** Compose sets `Europe/Istanbul`; the DAG's logical date (`ds`) can differ
  from the UTC calendar date around midnight. Pass explicit dates for deterministic local runs.
- **Resetting local state:** `make clean` removes raw partitions, the DuckDB file, dbt artifacts
  and caches. Docker volumes are removed with `docker compose down -v`.
