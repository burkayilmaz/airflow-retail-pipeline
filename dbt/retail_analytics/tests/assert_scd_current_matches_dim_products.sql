-- Fails if the current SCD Type 2 row for a product drifts from the latest-state dimension.

with current_scd as (
    select *
    from {{ ref('dim_products_scd') }}
    where is_current
)

select
    coalesce(d.product_id, c.product_id) as product_id
from {{ ref('dim_products') }} d
full outer join current_scd c
    on d.product_id = c.product_id
where
    d.product_id is null
    or c.product_id is null
    or d.title is distinct from c.title
    or d.category is distinct from c.category
    or d.brand is distinct from c.brand
    or d.sku is distinct from c.sku
    or d.price is distinct from c.price
    or d.net_price is distinct from c.net_price
    or d.discount_percentage is distinct from c.discount_percentage
    or d.rating is distinct from c.rating
    or d.stock is distinct from c.stock
    or d.stock_status is distinct from c.stock_status
    or d.availability_status is distinct from c.availability_status
    or d.inventory_value is distinct from c.inventory_value
