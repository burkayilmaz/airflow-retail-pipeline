-- Product dimension: one row per product from the latest snapshot.

select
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
    snapshot_date
from {{ ref('stg_products') }}
