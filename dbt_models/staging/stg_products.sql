-- stg_products.sql
with source as (
    select * from {{ source('silver', 'products') }}
)

select
    sku,
    product_name,
    category,
    sub_category,
    brand,
    cast(mrp as decimal(10,2)) as mrp,
    is_active
from source
