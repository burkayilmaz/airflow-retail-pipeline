-- Latest snapshot per product, with light cleaning and derived price fields.

with source as (
    select * from {{ source('raw', 'products_snapshots') }}
),

ranked as (
    select
        *,
        row_number() over (
            partition by product_id
            order by ingestion_date desc, loaded_at desc
        ) as row_num
    from source
)

select
    product_id,
    trim(title) as title,
    coalesce(nullif(trim(category), ''), 'unknown') as category,
    nullif(trim(brand), '') as brand,
    nullif(trim(sku), '') as sku,
    price,
    coalesce(discount_percentage, 0) as discount_percentage,
    rating,
    stock,
    availability_status,
    round(price * (1 - coalesce(discount_percentage, 0) / 100.0), 2) as net_price,
    round(price * stock, 2) as inventory_value,
    case
        when stock = 0 then 'Out of Stock'
        when stock < 20 then 'Low Stock'
        else 'Healthy'
    end as stock_status,
    ingestion_date as snapshot_date
from ranked
where row_num = 1
