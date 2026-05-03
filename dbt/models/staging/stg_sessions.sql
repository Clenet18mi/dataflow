with source as (
    select * from {{ source('bronze', 'raw_sessions') }}
),

cleaned as (
    select
        session_id,
        customer_id,
        started_at,
        ended_at,
        lower(device_type) as device_type,
        coalesce(pages_viewed, 0) as pages_viewed,
        order_id
    from source
),

deduped as (
    select *,
        row_number() over (partition by session_id order by started_at desc) as row_num
    from cleaned
)

select * exclude(row_num)
from deduped
where row_num = 1
