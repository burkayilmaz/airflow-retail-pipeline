-- Fails if a product does not have exactly one current row in the SCD Type 2 dimension.

select
    product_id,
    sum(case when is_current then 1 else 0 end) as current_versions,
    count(*) as total_versions
from {{ ref('dim_products_scd') }}
group by product_id
having sum(case when is_current then 1 else 0 end) <> 1
