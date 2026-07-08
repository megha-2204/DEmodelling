-- stg_orders.sql
-- Thin staging layer: light renaming/typing on top of Silver, one-to-one
-- with the source table. No business logic here — that lives in marts/.

with source as (
    select * from {{ source('silver', 'orders') }}
)

select
    order_id,
    customer_id,
    cast(order_date as timestamp)      as order_date,
    channel_name,
    platform,
    payment_method,
    payment_provider,
    cast(order_total as decimal(12,2))    as order_total,
    cast(discount_total as decimal(12,2)) as discount_total,
    cast(shipping_fee as decimal(10,2))   as shipping_fee,
    order_status,
    is_first_order
from source
