-- Category-level rollup combining catalog/inventory metrics with sales metrics.

with catalog as (
    select
        category,
        count(*) as products_in_catalog,
        round(avg(rating), 2) as avg_rating,
        sum(stock) as total_stock,
        round(sum(inventory_value), 2) as inventory_value
    from {{ ref('dim_products') }}
    group by category
),

sales as (
    select
        category,
        count(distinct cart_id) as carts_with_category,
        sum(quantity) as units_sold,
        round(sum(line_total), 2) as gross_revenue,
        round(sum(discounted_total), 2) as net_revenue,
        round(sum(discount_amount), 2) as discount_amount
    from {{ ref('fct_cart_items') }}
    group by category
)

select
    coalesce(c.category, s.category) as category,
    coalesce(c.products_in_catalog, 0) as products_in_catalog,
    coalesce(s.carts_with_category, 0) as carts_with_category,
    coalesce(s.units_sold, 0) as units_sold,
    coalesce(s.gross_revenue, 0) as gross_revenue,
    coalesce(s.net_revenue, 0) as net_revenue,
    coalesce(s.discount_amount, 0) as discount_amount,
    round(coalesce(s.discount_amount, 0) / nullif(s.gross_revenue, 0), 4) as discount_rate,
    round(coalesce(s.net_revenue, 0) / nullif(s.units_sold, 0), 2) as avg_selling_price,
    coalesce(c.avg_rating, 0) as avg_rating,
    coalesce(c.total_stock, 0) as total_stock,
    coalesce(c.inventory_value, 0) as inventory_value,
    round(
        coalesce(c.inventory_value, 0) / nullif(s.net_revenue, 0), 2
    ) as inventory_to_revenue_ratio
from catalog c
full outer join sales s
    on c.category = s.category
