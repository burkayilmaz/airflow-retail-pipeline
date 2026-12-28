-- Snowflake bootstrap for the optional cloud profile.
-- Replace <bucket>, <storage_integration> and (if needed) the warehouse/role values, then run
-- this once in a Snowflake worksheet before `DBT_TARGET=snowflake retail-pipeline dbt build`.
-- Raw Parquet files come from: retail-pipeline export-raw --s3-uri s3://<bucket>/retail

USE ROLE SYSADMIN;

CREATE WAREHOUSE IF NOT EXISTS RETAIL_WH
    WAREHOUSE_SIZE = XSMALL
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE;

CREATE DATABASE IF NOT EXISTS RETAIL;
USE DATABASE RETAIL;

CREATE SCHEMA IF NOT EXISTS RAW;
CREATE SCHEMA IF NOT EXISTS STAGING;
CREATE SCHEMA IF NOT EXISTS MARTS;
CREATE SCHEMA IF NOT EXISTS SNAPSHOTS;

CREATE OR REPLACE STAGE RAW.RETAIL_S3_STAGE
    URL = 's3://<bucket>/retail/raw/'
    STORAGE_INTEGRATION = <storage_integration>
    FILE_FORMAT = (TYPE = PARQUET);

CREATE OR REPLACE TABLE RAW.PRODUCTS_SNAPSHOTS (
    ingestion_date DATE NOT NULL,
    product_id NUMBER NOT NULL,
    title VARCHAR NOT NULL,
    category VARCHAR,
    price FLOAT,
    discount_percentage FLOAT,
    rating FLOAT,
    stock NUMBER,
    brand VARCHAR,
    sku VARCHAR,
    availability_status VARCHAR,
    loaded_at TIMESTAMP_NTZ NOT NULL
);

CREATE OR REPLACE TABLE RAW.CARTS_SNAPSHOTS (
    ingestion_date DATE NOT NULL,
    cart_id NUMBER NOT NULL,
    user_id NUMBER,
    total FLOAT,
    discounted_total FLOAT,
    total_products NUMBER,
    total_quantity NUMBER,
    loaded_at TIMESTAMP_NTZ NOT NULL
);

CREATE OR REPLACE TABLE RAW.CART_ITEMS_SNAPSHOTS (
    ingestion_date DATE NOT NULL,
    cart_id NUMBER NOT NULL,
    line_number NUMBER NOT NULL,
    product_id NUMBER NOT NULL,
    title VARCHAR,
    price FLOAT,
    quantity NUMBER,
    total FLOAT,
    discount_percentage FLOAT,
    discounted_total FLOAT,
    loaded_at TIMESTAMP_NTZ NOT NULL
);

-- Repeat the COPY INTO statements after each export (or schedule them) to load new
-- snapshots. Staging models deduplicate to the latest snapshot per entity.
COPY INTO RAW.PRODUCTS_SNAPSHOTS
    FROM @RAW.RETAIL_S3_STAGE/products_snapshots.parquet
    FILE_FORMAT = (TYPE = PARQUET)
    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

COPY INTO RAW.CARTS_SNAPSHOTS
    FROM @RAW.RETAIL_S3_STAGE/carts_snapshots.parquet
    FILE_FORMAT = (TYPE = PARQUET)
    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

COPY INTO RAW.CART_ITEMS_SNAPSHOTS
    FROM @RAW.RETAIL_S3_STAGE/cart_items_snapshots.parquet
    FILE_FORMAT = (TYPE = PARQUET)
    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
