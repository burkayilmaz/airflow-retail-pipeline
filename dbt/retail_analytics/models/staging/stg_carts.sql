-- Latest snapshot per cart.

with source as (
    select * from {{ source('raw', 'carts_snapshots') }}
),

ranked as (
    select
        *,
        row_number() over (
            partition by cart_id
            order by ingestion_date desc, loaded_at desc
        ) as row_num
    from source
)

select
    cart_id,
    user_id,
    total as cart_total,
    discounted_total,
    round(total - discounted_total, 2) as discount_amount,
    total_products,
    total_quantity,
    ingestion_date as snapshot_date
from ranked
where row_num = 1
