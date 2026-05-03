-- dbt/models/staging/stg_sessions.sql

with source as (
    select * from {{ source('bronze', 'raw_sessions') }}
),

cleaned as (
    select
        session_id,
        user_id,
        started_at::timestamp as started_at,
        ended_at::timestamp as ended_at,
        lower(trim(device_type)) as device_type,
        lower(trim(source)) as acquisition_source,
        converted::boolean as is_converted,
        order_id::uuid as order_id,
        _ingested_at,
        _run_id
    from source
    where session_id is not null
),

deduped as (
    select 
        *,
        row_number() over (partition by session_id order by _ingested_at desc) as row_num
    from cleaned
)

select * exclude(row_num) from deduped where row_num = 1
