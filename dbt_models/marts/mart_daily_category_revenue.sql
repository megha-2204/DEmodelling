-- mart_daily_category_revenue.sql
-- Business-facing mart: daily GMV and order count by product category.
-- Powers the "category performance" dashboard.

with items as (
    select * from {{ ref('stg_order_items') }}
),

products as (
    select * from {{ ref('stg_products') }}
),

orders as (
    select * from {{ ref('stg_orders') }}
)

select
    date_trunc('day', o.order_date) as order_day,
    p.category,
    p.sub_category,
    count(distinct o.order_id)      as order_count,
    sum(i.line_total)               as gmv,
    sum(i.quantity)                 as units_sold
from items i
join orders o   on i.order_id = o.order_id
join products p on i.sku = p.sku
where o.order_status != 'Cancelled'
group by 1, 2, 3
