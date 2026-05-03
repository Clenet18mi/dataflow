-- dbt/models/staging/stg_orders.sql

with source as (
    select * from {{ source('bronze', 'raw_orders') }}
),

cleaned as (
    select
        order_id::uuid as order_id,
        customer_id::uuid as customer_id,
        created_at::timestamp as created_at,
        updated_at::timestamp as updated_at,
        lower(trim(status)) as status,
        case 
            when total_amount < 0 then null 
            else total_amount::numeric(10,2) 
        end as total_amount,
        upper(trim(currency)) as currency,
        upper(trim(shipping_country)) as shipping_country,
        lower(trim(payment_method)) as payment_method,
        nullif(trim(discount_code), '') as discount_code,
        _ingested_at,
        _run_id
    from source
    where order_id is not null
),

deduped as (
    select 
        *,
        row_number() over (partition by order_id order by updated_at desc, _ingested_at desc) as row_num
    from cleaned
)

select * exclude(row_num) from deduped where row_num = 1
