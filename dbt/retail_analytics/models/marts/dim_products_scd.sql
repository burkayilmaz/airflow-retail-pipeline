-- SCD Type 2 product dimension: one row per product version with validity period.
-- Source is the dbt snapshot (snapshots.products_snapshot), which tracks price/stock and
-- other attribute changes via check strategy on every dbt build.

select
    dbt_scd_id as product_version_id,
    product_id,
    title,
    category,
    coalesce(brand, 'Unknown') as brand,
    sku,
    price,
    net_price,
    discount_percentage,
    rating,
    stock,
    stock_status,
    availability_status,
    inventory_value,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    (dbt_valid_to is null) as is_current,
    row_number() over (
        partition by product_id
        order by dbt_valid_from, dbt_scd_id
    ) as version_number
from {{ ref('products_snapshot') }}
