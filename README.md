# airflow-retail-pipeline

[![CI](https://github.com/burkayilmaz/airflow-retail-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/burkayilmaz/airflow-retail-pipeline/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10-017CEE?logo=apacheairflow&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-1.x-FF694B?logo=dbt&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-1.x-FFF000?logo=duckdb&logoColor=black)
![Streamlit](https://img.shields.io/badge/Streamlit-1.x-FF4B4B?logo=streamlit&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)

End-to-end retail analytics pipeline that ingests a public product & cart API into dated
raw JSON snapshots, loads them into a DuckDB warehouse, transforms them with dbt, runs
daily on Apache Airflow and serves the marts through an interactive Streamlit dashboard —
fully reproducible with free, local tools.

## Why this project

A retail business needs reliable answers to questions like:

- Which categories and products drive revenue, and how much discounting is eroding it?
- Which items are low on stock relative to catalog size and sales?
- How are baskets distributed (single-item vs. large baskets)?
- How does the product catalog and inventory change day over day?

This pipeline builds and tests the data behind those answers. It is intentionally small enough
to run on a laptop, but follows patterns used in production: partitioned snapshots, idempotent
loads, orchestration with retries, layered dbt models and automated data-quality tests.

## Architecture

```mermaid
flowchart LR
    API["DummyJSON API<br/>/products + /carts"] -->|"Python extractor<br/>retry + validation<br/>atomic writes"| RAW[("Raw JSON lake<br/>data/raw/ingestion_date=YYYY-MM-DD/")]
    RAW -->|"idempotent loader<br/>delete + insert per date"| DB[("DuckDB<br/>raw.*_snapshots")]
    DB --> STG["dbt staging views<br/>latest snapshot per entity"]
    STG --> MARTS["dbt marts<br/>dimensions, facts, aggregates"]
    STG --> SNAP["dbt snapshot<br/>products_snapshot"] --> SCD["marts.dim_products_scd<br/>SCD Type 2 history"]
    MARTS --> DASH["Streamlit dashboard<br/>KPIs · categories · products · SCD2"]
    SCD --> DASH
    subgraph AIRFLOW["Apache Airflow · daily DAG"]
        E["extract_snapshot"] --> L["load_duckdb"] --> T["dbt_build"]
    end
    AIRFLOW -. orchestrates .-> RAW
```

Detailed flow, schema and failure-handling notes: [`docs/architecture.md`](docs/architecture.md).

## Stack

| Layer | Tool | Role |
|---|---|---|
| Ingestion | Python 3.11+, `requests` | Fetch products & carts, validate payloads, write dated raw snapshots with retries |
| Storage | Local JSON lake + DuckDB | Dated raw partitions + columnar analytical warehouse (zero external services) |
| Transformation | dbt (`dbt-duckdb`) | Staging views and tested mart tables (dims, facts, aggregates) |
| Orchestration | Apache Airflow 2.10 | Daily DAG with retries, task isolation and XCom summaries |
| Alerting | Slack webhook / SMTP email | `on_failure_callback` sends task failure summaries; no-op when unset |
| Dashboard | Streamlit | Read-only interactive dashboard over the marts and SCD Type 2 price history |
| Metadata DB | PostgreSQL 16 (Docker) | Airflow metadata database |
| Quality | pytest, Streamlit AppTest, dbt data tests, Ruff | 46 pytest tests, 49 dbt tests (43 generic + 6 singular), Ruff lint |
| CI | GitHub Actions | Lint + full test suite on Python 3.11 and 3.12 |

**Data source:** [`dummyjson.com`](https://dummyjson.com) — free public demo API (no API key).
A live run in December 2026 returned **194 products**, **208 carts** and **800 cart line items**
across 24 categories.

## Data model

| Schema | Table / model | Grain | Description |
|---|---|---|---|
| `raw` | `products_snapshots` | product × ingestion date | Raw product attributes from the API |
| `raw` | `carts_snapshots` | cart × ingestion date | Cart totals and quantities |
| `raw` | `cart_items_snapshots` | cart line × ingestion date | Nested cart products flattened |
| `staging` | `stg_products` | one row per product | Latest snapshot, cleaned fields, stock status, net price |
| `staging` | `stg_carts` | one row per cart | Latest snapshot, discount amount |
| `staging` | `stg_cart_items` | one row per cart line | Latest snapshot of nested items |
| `marts` | `dim_products` | one row per product | Product dimension with rating, stock health, inventory value |
| `marts` | `fct_cart_items` | one row per cart line | Fact table enriched with product category and title |
| `marts` | `mart_product_performance` | one row per product | Units, revenue, discount, overall & category revenue rank |
| `marts` | `mart_category_performance` | one row per category | Catalog, inventory and revenue metrics per category |
| `marts` | `mart_cart_summary` | one row per cart | Basket totals, discount rate, basket-size band |
| `snapshots` | `products_snapshot` | product × version | dbt snapshot table with `dbt_valid_from` / `dbt_valid_to` and tracked attributes |
| `marts` | `dim_products_scd` | product × version | SCD Type 2 dimension: `valid_from`, `valid_to`, `is_current`, `version_number` |

### SCD Type 2 product history

`snapshots/products_snapshot.sql` tracks price/stock and other product attribute changes
using dbt's **check** strategy over `stg_products` (tracked columns: `title`, `category`,
`brand`, `sku`, `price`, `discount_percentage`, `rating`, `stock`, `availability_status`).
It runs as part of every `dbt build` — no extra Airflow task or CLI step is needed:

```text
dbt build: stg_products (view) -> products_snapshot (snapshot) -> dim_products_scd (table)
```

- First run creates version 1 for every product (`dbt_valid_to` null, `is_current` true).
- A later ingestion date creates a new version **only** when a tracked attribute changes:
  the old row is closed with `dbt_valid_to = now` and a new active row starts at
  `dbt_valid_from = now`. Unchanged products keep their single active row, and re-running
  `dbt build` on the same data is a no-op (no duplicate versions).
- `marts.dim_products_scd` exposes the SCD2 dimension with a surrogate
  `product_version_id`, `valid_from`, `valid_to`, `is_current` and `version_number`.
  `marts.dim_products` stays the lightweight latest-state dimension used by the marts; a
  singular test asserts the current SCD row matches it.
- Validity timestamps are dbt run timestamps (when the change was observed). Backfilling an
  older ingestion date after newer data has been loaded does not rewrite observed history,
  because staging always exposes the latest snapshot per product.

Example — price/stock history for one product:

```sql
select valid_from, valid_to, price, stock, stock_status, is_current
from marts.dim_products_scd
where product_id = 1
order by version_number;
```

### Sample results (live run)

Top 5 categories by net revenue:

| category | units_sold | gross_revenue | net_revenue | discount_rate |
|---|---:|---:|---:|---:|
| vehicle | 60 | 1,875,999.40 | 1,682,064.05 | 10.3% |
| motorcycle | 84 | 669,999.16 | 609,460.61 | 9.0% |
| mens-watches | 72 | 644,849.28 | 593,063.86 | 8.0% |
| womens-watches | 45 | 282,859.55 | 249,189.51 | 11.9% |
| laptops | 56 | 91,899.44 | 85,006.24 | 7.5% |

Inventory health split: **153 Healthy**, **37 Low Stock** (< 20 units), **4 Out of Stock**.

## Quick start

### Option A — Local pipeline (no Docker, no Airflow)

Requirements: Python 3.11+.

```bash
make setup                          # create .venv, install package + dev/dashboard deps
.venv/bin/retail-pipeline run       # extract -> load -> dbt build for today (UTC)
# or for a specific date:
.venv/bin/retail-pipeline run --date 2026-12-23
make dashboard                      # Streamlit UI at http://localhost:8501
```

Inspect the result:

```bash
.venv/bin/python - <<'PY'
import duckdb
con = duckdb.connect("data/warehouse/retail.duckdb", read_only=True)
print(con.execute("""
    select category, units_sold, net_revenue
    from marts.mart_category_performance
    order by net_revenue desc
    limit 5
""").fetchall())
PY
```

Other CLI commands: `retail-pipeline extract --date ...`, `retail-pipeline load --date ...`,
`retail-pipeline dbt build`, `retail-pipeline dbt test`.

### Option B — Airflow (Docker Compose)

Requirements: Docker Desktop / Docker Engine with Compose v2.

```bash
cp .env.example .env                # optional: change local Airflow admin credentials
docker compose up -d --build        # starts postgres, airflow-init, scheduler, webserver
```

Open **http://localhost:8080** (default login `admin` / `admin`), unpause
`retail_analytics_pipeline` and trigger it. Or do it from the terminal:

```bash
make trigger                        # unpause + trigger DAG
docker compose logs -f airflow-scheduler
```

The DAG runs daily (`@daily`), has `catchup=False`, `max_active_runs=1` and 2 retries per task
with a 2-minute delay. The warehouse file lives in the `retail_data` Docker volume and is shared
by scheduler tasks.

To start the Airflow stack together with the containerized dashboard (reads the same
`retail_data` volume read-only):

```bash
docker compose --profile dashboard up -d --build   # or: make up-all
make dashboard-up                                  # dashboard container only
```

### Failure notifications

The DAG registers `retail_pipeline.notifications.notify_failure` as its `on_failure_callback`.
When a task fails after its retries, it sends a compact summary (DAG, task, run, logical date,
attempt, error, log URL) to every configured channel:

| Channel | Environment variables |
|---|---|
| Slack incoming webhook | `RETAIL_ALERT_WEBHOOK_URL` |
| SMTP email | `RETAIL_ALERT_EMAIL_TO` (comma-separated), `RETAIL_ALERT_EMAIL_FROM`, `RETAIL_ALERT_SMTP_HOST`, `RETAIL_ALERT_SMTP_PORT` (default `587`), `RETAIL_ALERT_SMTP_USER`, `RETAIL_ALERT_SMTP_PASSWORD`, `RETAIL_ALERT_SMTP_STARTTLS` (default `true`) |

Set one or both in `.env`; with neither configured the callback is a no-op and failures stay in
Airflow logs. Delivery failures are logged as warnings and never raise, so they cannot mask the
original task failure. `.env.example` lists all variables, and `docker-compose.yml` forwards
them to the Airflow containers.

## Dashboard

![Retail analytics dashboard overview](docs/dashboard_overview.png)

The Streamlit app reads the DuckDB warehouse **read-only** and turns the marts into four tabs:

- **Overview** — net/gross revenue, discounts, units sold, average basket, net revenue by
  category, inventory health and basket-size bands.
- **Categories** — the full `mart_category_performance` table plus a category drill-down with
  its top products.
- **Products** — searchable/filterable product explorer over `mart_product_performance`
  (category, stock status, title/brand search, revenue ranks).
- **Price history (SCD2)** — version timeline, list vs. net price chart and version table for
  `dim_products_scd`, plus a cross-product change log with before/after price, discount and
  stock for every version created by the dbt snapshot.

```bash
make dashboard
# or: .venv/bin/streamlit run dashboard/app.py
# custom warehouse: RETAIL_WAREHOUSE_PATH=/path/to/retail.duckdb make dashboard
# containerized against the Compose volume: make dashboard-up (or make up-all)
```

The app opens its own short-lived read-only DuckDB connection per query, so the Streamlit
process never holds DuckDB's write lock; cached results are keyed on the warehouse file's
mtime, and the sidebar has a **Refresh data** button. In Docker Compose, the `dashboard`
profile mounts the `retail_data` volume read-only at `/data` and serves on port `8501`.

![SCD Type 2 price history tab](docs/dashboard_price_history.png)

*Screenshots from a local demo run: 194 products across two snapshot days with five product
changes (price, discount and stock) to exercise the SCD2 history.*

## Testing

```bash
make test                           # 46 pytest tests (dbt, dashboard and alerting tests)
make lint                           # Ruff
```

What is covered:

- **Extractor:** happy path, idempotent overwrite, dated partitions, HTTP error, malformed JSON,
  missing list key, empty response, missing record `id`, connection errors (mocked HTTP).
- **Loader:** schema creation, row mapping, idempotent reload, multi-date append, missing files,
  manifest count mismatch, transaction rollback on failure.
- **Orchestration:** step order, dbt command/env construction, CLI summaries, `--skip-dbt`.
- **dbt integration (offline):** builds the full project on a deterministic fixture snapshot and
  asserts category metrics, ranking, basket bands and stock status.
- **SCD Type 2 (offline):** loads two dated fixture snapshots; price/stock changes create new
  versions with closed, contiguous validity periods, an unchanged product keeps one row,
  re-running `dbt build` creates no extra versions, and a price/stock history query returns
  both versions.
- **Dashboard:** query helpers are tested against a two-day fixture warehouse with an SCD2
  price/stock change (overview KPIs, category/product filters, inventory health, basket
  bands, version history, change log, missing/empty warehouse errors) and two Streamlit
  `AppTest` smoke tests render the full app and the missing-warehouse state.
- **Failure notifications:** message formatting from Airflow callback contexts (including
  missing context and long-error truncation), Slack webhook payload/HTTP error handling, SMTP
  STARTTLS/login/message delivery, and failure isolation (callback never raises, one broken
  channel does not block the other, no-op when unconfigured).
- **dbt data tests (49 total):** 43 generic schema tests (`unique`, `not_null`,
  `accepted_values`) plus 6 singular tests: cart-line grain uniqueness, category revenue
  reconciliation with the fact table, discounted totals never exceeding gross totals,
  SCD2 single current version per product, contiguous non-overlapping validity periods, and
  current SCD rows matching `dim_products`.

CI (GitHub Actions) runs Ruff and the full pytest suite on Python 3.11 and 3.12 for every push
and pull request.

## Project structure

```text
.
├── dags/
│   └── retail_pipeline.py          # Airflow DAG (extract -> load -> dbt build)
├── dashboard/
│   └── app.py                      # Streamlit dashboard (overview, categories, products, SCD2)
├── dbt/retail_analytics/
│   ├── macros/generate_schema_name.sql
│   ├── models/staging/             # stg_* views + sources.yml + schema tests
│   ├── models/marts/               # dim/fct/mart tables incl. dim_products_scd + tests
│   ├── snapshots/products_snapshot.sql  # SCD Type 2 dbt snapshot (check strategy)
│   └── tests/                      # singular dbt reconciliation & SCD2 invariant tests
├── src/retail_pipeline/
│   ├── config.py                   # env-driven settings
│   ├── dashboard_data.py           # read-only DuckDB queries behind the dashboard
│   ├── extract.py                  # DummyJSON extractor with retries + atomic snapshot writes
│   ├── load.py                     # DuckDB loader (transactional, idempotent per date)
│   ├── notifications.py            # Slack webhook / SMTP email on_failure_callback
│   ├── pipeline.py                 # shared runner used by CLI and Airflow
│   └── cli.py                      # `retail-pipeline` command
├── tests/                          # pytest unit, dbt integration, dashboard and alerting tests
├── .streamlit/config.toml          # dashboard theme and minimal toolbar
├── Dockerfile                      # Airflow image with project dependencies
├── Dockerfile.dashboard            # Streamlit dashboard image (Compose `dashboard` profile)
├── docker-compose.yml              # Postgres + Airflow + optional dashboard profile
├── Makefile                        # setup / run / test / dashboard / up / trigger shortcuts
└── docs/
    ├── architecture.md             # design notes, schema and failure handling
    ├── dashboard_overview.png      # dashboard screenshot (Overview tab)
    └── dashboard_price_history.png # dashboard screenshot (Price history tab)
```

## Design decisions

- **Snapshot partitions over blind appends:** every ingestion date gets its own raw partition
  and a manifest with record counts and ingestion timestamp. Re-running a date replaces the
  partition atomically instead of duplicating data.
- **Idempotent, transactional loading:** the loader verifies the manifest, deletes existing rows
  for that date and re-inserts inside a single DuckDB transaction — safe for Airflow retries and
  manual re-runs.
- **Latest-snapshot dedupe in staging:** dbt picks the newest snapshot per entity with
  `row_number()`, which keeps staging deterministic as history grows.
- **SCD Type 2 via a dbt snapshot, not bespoke merge SQL:** the snapshot's check strategy
  versions a product only when a tracked price/stock/catalog attribute changes, runs inside
  every `dbt build`, and is guarded by singular tests for single-current-row, contiguous
  validity periods and reconciliation with `dim_products`.
- **Fail loudly on bad payloads:** the extractor validates HTTP status, JSON shape, list key,
  non-empty records and presence of `id` *before* writing anything, so a partial run never
  produces a half-valid partition.
- **Read-only dashboard on the same marts:** the Streamlit app opens short-lived read-only
  DuckDB connections and never writes to the warehouse. Its SQL lives in `dashboard_data.py`
  so it is unit-tested against a two-day SCD2 fixture and smoke-tested with Streamlit's
  `AppTest`.
- **Failure alerts as a non-raising callback:** `notify_failure` reads `RETAIL_ALERT_*` env
  vars at call time, fans out to a Slack webhook and/or SMTP email, and swallows delivery
  errors with a warning so Airflow still records the original task failure.
- **Local-first, free stack:** DuckDB + Dockerized Airflow + public API means zero cloud cost
  and one-command reproducibility for reviewers.

## Next steps

- Add a cloud profile (S3 + BigQuery/Snowflake) behind the same dbt models.

## License

[MIT](LICENSE)
