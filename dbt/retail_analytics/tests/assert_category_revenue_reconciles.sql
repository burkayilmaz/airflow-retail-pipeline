-- Fails if category-level gross revenue does not reconcile with the line-item fact table.

with mart as (
    select round(sum(gross_revenue), 2) as total_gross_revenue
    from {{ ref('mart_category_performance') }}
),

fact as (
    select round(sum(line_total), 2) as total_gross_revenue
    from {{ ref('fct_cart_items') }}
)

select
    mart.total_gross_revenue as mart_total,
    fact.total_gross_revenue as fact_total
from mart
cross join fact
where abs(mart.total_gross_revenue - fact.total_gross_revenue) > 0.05
