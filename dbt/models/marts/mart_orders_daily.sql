with orders as (
    select 
        date_trunc('day', created_at) as order_date,
        shipping_country,
        status,
        count(order_id) as total_orders,
        count(distinct customer_id) as unique_customers,
        sum(case when status = 'confirmed' then total_amount else 0 end) as confirmed_revenue,
        sum(total_amount) as gross_revenue
    from {{ ref('int_orders_enriched') }}
    group by 1, 2, 3
)

select * from orders
