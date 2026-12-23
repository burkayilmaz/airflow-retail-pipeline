-- Fails if the cart line-item fact table is not unique on (cart_id, line_number).

select
    cart_id,
    line_number,
    count(*) as duplicate_rows
from {{ ref('fct_cart_items') }}
group by cart_id, line_number
having count(*) > 1
