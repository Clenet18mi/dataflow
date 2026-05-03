with orders as (
    select * from {{ ref('stg_orders') }}
),
countries as (
    select * from {{ ref('dim_countries') }}
)

select
    o.*,
    c.name_fr as country_name,
    c.is_zone_euro,
    case when row_number() over (partition by o.customer_id order by o.created_at) = 1 
         then true else false end as is_first_order
from orders o
left join countries c on o.shipping_country = c.code
