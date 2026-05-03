-- dbt/models/intermediate/int_orders_enriched.sql

with orders as (
    select * from {{ ref('stg_orders') }}
),

countries as (
    select * from {{ ref('dim_countries') }}
),

enriched as (
    select
        o.*,
        c.country_name,
        c.continent,
        c.is_euro_zone,
        date_trunc('month', o.created_at)::date as order_month,
        row_number() over (partition by o.customer_id order by o.created_at) = 1 as is_first_order
    from orders o
    left join countries c on o.shipping_country = c.country_code
)

select * from enriched
