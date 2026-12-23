-- Fails if any cart line has a discounted total greater than its gross total.

select
    cart_id,
    line_number,
    line_total,
    discounted_total
from {{ ref('fct_cart_items') }}
where discounted_total > line_total + 0.01
