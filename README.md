# airflow-retail-pipeline

End-to-end retail analytics pipeline that ingests a public product & cart API into a local
data lake, loads it into a DuckDB warehouse, transforms it with dbt, and orchestrates
everything with Apache Airflow.

> 🚧 Project is under active development. Pipeline stages are being added incrementally.

## Problem

A retail business needs reliable daily answers to questions such as:

- Which product categories drive revenue and margin?
- Which products are overstocked relative to demand?
- How do discounts affect basket value?
- Is the product catalog / inventory changing over time?

This project builds the data pipeline behind those answers, using only free and local tools
so anyone can reproduce it.

## Data source

[`dummyjson.com`](https://dummyjson.com) — public demo API exposing **products** and **carts**
(no API key required). Each run stores a timestamped raw snapshot, so the warehouse can
track catalog and inventory changes over time.

## Stack

| Layer | Tool |
|---|---|
| Ingestion | Python, `requests` |
| Storage | Local data lake (`data/raw`) + DuckDB warehouse |
| Transformation | dbt (`dbt-duckdb`) |
| Orchestration | Apache Airflow (Docker Compose, LocalExecutor + Postgres metadata DB) |
| Testing | pytest, dbt tests, GitHub Actions |

## Planned architecture

```
DummyJSON API ──▶ Python extractor ──▶ data/raw/ingestion_date=YYYY-MM-DD/*.json
                                              │
                                              ▼
                                    DuckDB raw schema
                                              │
                                              ▼
                                   dbt staging ──▶ dbt marts
                                              │
                                              ▼
                                   Airflow DAG (daily) + CI tests
```

## Roadmap

- [ ] Project scaffold, tooling and docs
- [ ] Idempotent API extractor with raw snapshot storage
- [ ] DuckDB loader (raw schema, keyed by ingestion date)
- [ ] dbt staging & mart models with schema tests
- [ ] Airflow DAG + Docker Compose environment
- [ ] Unit tests + GitHub Actions CI
- [ ] Dashboard / example queries (later)

## License

[MIT](LICENSE)
