-- dbt/models/marts/mart_funnel_conversion.sql

with sessions as (
    select * from {{ ref('stg_sessions') }}
),

daily_funnel as (
    select
        started_at::date as session_date,
        device_type,
        acquisition_source,
        count(distinct session_id) as total_sessions,
        count(distinct case when is_converted then session_id end) as converted_sessions,
        {{ safe_divide('count(distinct case when is_converted then session_id end)', 'count(distinct session_id)') }} as conversion_rate
    from sessions
    group by 1, 2, 3
)

select * from daily_funnel
