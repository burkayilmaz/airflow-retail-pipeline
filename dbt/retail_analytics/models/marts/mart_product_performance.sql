-- Product-level sales and inventory performance with overall and category revenue ranks.

with sales as (
    select
        product_id,
        count(distinct cart_id) as carts_count,
        sum(quantity) as units_sold,
        round(sum(line_total), 2) as gross_revenue,
        round(sum(discounted_total), 2) as net_revenue,
        round(sum(discount_amount), 2) as discount_amount
    from {{ ref('fct_cart_items') }}
    group by product_id
),

joined as (
    select
        p.product_id,
        p.title,
        p.category,
        p.brand,
        p.price,
        p.net_price,
        p.rating,
        p.stock,
        p.stock_status,
        p.inventory_value,
        coalesce(s.carts_count, 0) as carts_count,
        coalesce(s.units_sold, 0) as units_sold,
        coalesce(s.gross_revenue, 0) as gross_revenue,
        coalesce(s.net_revenue, 0) as net_revenue,
        coalesce(s.discount_amount, 0) as discount_amount
    from {{ ref('dim_products') }} p
    left join sales s
        on p.product_id = s.product_id
)

select
    *,
    rank() over (order by net_revenue desc, product_id) as revenue_rank_overall,
    rank() over (
        partition by category
        order by net_revenue desc, product_id
    ) as revenue_rank_in_category
from joined
