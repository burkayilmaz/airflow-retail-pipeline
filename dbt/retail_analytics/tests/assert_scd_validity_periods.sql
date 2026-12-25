-- Fails if SCD Type 2 validity periods overlap, leave gaps, or mislabel the current row.

with ordered as (
    select
        product_id,
        version_number,
        valid_from,
        valid_to,
        is_current,
        lead(valid_from) over (
            partition by product_id
            order by version_number
        ) as next_valid_from
    from {{ ref('dim_products_scd') }}
)

select
    product_id,
    version_number,
    valid_from,
    valid_to,
    next_valid_from,
    is_current
from ordered
where
    (is_current and valid_to is not null)
    or (not is_current and valid_to is null)
    or (valid_to is not null and valid_to <= valid_from)
    or (next_valid_from is not null and valid_to is distinct from next_valid_from)
    or (next_valid_from is null and valid_to is not null)
