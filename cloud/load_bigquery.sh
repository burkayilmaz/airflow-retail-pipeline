#!/usr/bin/env bash
# Load raw Parquet exports into BigQuery for the optional cloud profile.
#
# Usage:
#   export RETAIL_BQ_PROJECT=my-gcp-project
#   export RETAIL_BQ_LOCATION=US
#   ./cloud/load_bigquery.sh [export_dir]   # default: data/export
#
# Requires the Google Cloud SDK (`bq`) and application-default or user credentials.
set -euo pipefail

: "${RETAIL_BQ_PROJECT:?Set RETAIL_BQ_PROJECT to your GCP project id}"
EXPORT_DIR="${1:-data/export}"
LOCATION="${RETAIL_BQ_LOCATION:-US}"

for table in products_snapshots carts_snapshots cart_items_snapshots; do
  parquet="${EXPORT_DIR}/raw/${table}.parquet"
  if [[ ! -f "${parquet}" ]]; then
    echo "Missing ${parquet}; run 'retail-pipeline export-raw' first." >&2
    exit 1
  fi
done

TARGET_DATASET="${RETAIL_BQ_DATASET:-retail_analytics}"
for dataset in raw staging marts snapshots "${TARGET_DATASET}"; do
  if ! bq --project_id "${RETAIL_BQ_PROJECT}" show --dataset "${dataset}" >/dev/null 2>&1; then
    bq --project_id "${RETAIL_BQ_PROJECT}" mk --dataset --location "${LOCATION}" "${dataset}"
  fi
done

for table in products_snapshots carts_snapshots cart_items_snapshots; do
  bq --project_id "${RETAIL_BQ_PROJECT}" load \
    --source_format=PARQUET \
    --autodetect \
    --replace \
    "raw.${table}" \
    "${EXPORT_DIR}/raw/${table}.parquet"
done
