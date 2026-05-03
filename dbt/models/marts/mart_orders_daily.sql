-- dbt/models/marts/mart_orders_daily.sql

with orders as (
    select * from {{ ref('int_orders_enriched') }}
),

daily_metrics as (
    select
        created_at::date as order_date,
        shipping_country,
        country_name,
        continent,
        status,
        payment_method,
        count(distinct order_id) as total_orders,
        count(distinct customer_id) as unique_customers,
        sum(total_amount) as gross_revenue,
        sum(case when status = 'delivered' then total_amount else 0 end) as net_revenue,
        avg(total_amount) as avg_order_value
    from orders
    group by 1, 2, 3, 4, 5, 6
)

select * from daily_metrics
