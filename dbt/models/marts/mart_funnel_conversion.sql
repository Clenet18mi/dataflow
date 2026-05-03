with funnel as (
    select
        date_trunc('week', started_at) as event_week,
        device_type,
        count(session_id) as sessions,
        sum(case when is_bounced then 1 else 0 end) as bounced_sessions,
        count(order_id) as converted_sessions
    from {{ ref('stg_sessions') }}
    group by 1, 2
)

select
    *,
    {{ safe_divide('converted_sessions', 'sessions') }} as conversion_rate,
    {{ safe_divide('bounced_sessions', 'sessions') }} as bounce_rate
from funnel
