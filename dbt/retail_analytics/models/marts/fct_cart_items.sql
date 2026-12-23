-- Cart line-item fact table (grain: one cart line). Enriched with product attributes.

select
    ci.cart_id,
    ci.line_number,
    ci.product_id,
    coalesce(p.title, ci.product_title) as product_title,
    coalesce(p.category, 'unknown') as category,
    ci.unit_price,
    ci.quantity,
    ci.line_total,
    ci.discount_percentage,
    ci.discounted_total,
    round(ci.line_total - ci.discounted_total, 2) as discount_amount,
    ci.snapshot_date
from {{ ref('stg_cart_items') }} ci
left join {{ ref('stg_products') }} p
    on ci.product_id = p.product_id
