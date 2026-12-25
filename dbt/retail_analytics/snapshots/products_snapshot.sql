{% snapshot products_snapshot %}

{{
    config(
        unique_key='product_id',
        strategy='check',
        check_cols=[
            'title',
            'category',
            'brand',
            'sku',
            'price',
            'discount_percentage',
            'rating',
            'stock',
            'availability_status',
        ],
    )
}}

-- Current cleaned product state. dbt's check strategy only creates a new SCD row when one
-- of the tracked attributes changes; unchanged products keep their active row untouched.

select
    product_id,
    title,
    category,
    brand,
    sku,
    price,
    net_price,
    discount_percentage,
    rating,
    stock,
    stock_status,
    availability_status,
    inventory_value
from {{ ref('stg_products') }}

{% endsnapshot %}
