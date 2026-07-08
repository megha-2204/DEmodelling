-- stg_customers.sql
with source as (
    select * from {{ source('silver', 'customers') }}
)

select
    customer_id,
    full_name,
    email_hash,
    phone_hash,
    gender,
    city,
    state,
    tier,
    signup_channel,
    cast(signup_date as date) as signup_date
from source
