with source as (
    select * from {{ source('bronze', 'raw_orders') }}
),

cleaned as (
    select
        order_id::uuid as order_id,
        customer_id::uuid as customer_id,
        lower(trim(status)) as status,
        coalesce(total_amount, 0) as total_amount,
        upper(currency) as currency,
        upper(shipping_country) as shipping_country,
        created_at,
        updated_at
    from source
    where order_id is not null
),

deduped as (
    select *,
        row_number() over (partition by order_id order by updated_at desc) as row_num
    from cleaned
)

select * exclude(row_num)
from deduped
where row_num = 1
