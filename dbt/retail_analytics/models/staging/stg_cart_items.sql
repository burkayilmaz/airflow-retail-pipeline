-- Latest snapshot per cart line item.

with source as (
    select * from {{ source('raw', 'cart_items_snapshots') }}
),

ranked as (
    select
        *,
        row_number() over (
            partition by cart_id, line_number
            order by ingestion_date desc, loaded_at desc
        ) as row_num
    from source
)

select
    cart_id,
    line_number,
    product_id,
    trim(title) as product_title,
    price as unit_price,
    quantity,
    total as line_total,
    coalesce(discount_percentage, 0) as discount_percentage,
    coalesce(discounted_total, total) as discounted_total,
    ingestion_date as snapshot_date
from ranked
where row_num = 1
