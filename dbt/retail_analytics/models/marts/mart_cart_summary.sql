-- Basket-level summary: one row per cart.

select
    c.cart_id,
    c.user_id,
    c.total_products,
    c.total_quantity,
    c.cart_total,
    c.discounted_total,
    c.discount_amount,
    round(c.discount_amount / nullif(c.cart_total, 0), 4) as discount_rate,
    round(c.cart_total / nullif(c.total_quantity, 0), 2) as avg_unit_price,
    case
        when c.total_quantity = 1 then 'Single item'
        when c.total_quantity <= 3 then 'Small basket (2-3)'
        when c.total_quantity <= 6 then 'Medium basket (4-6)'
        else 'Large basket (7+)'
    end as basket_size_band,
    c.snapshot_date
from {{ ref('stg_carts') }} c
