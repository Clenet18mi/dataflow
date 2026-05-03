with source as (
    select * from {{ source('bronze', 'raw_products') }}
),

cleaned as (
    select
        product_id,
        name,
        category,
        subcategory,
        price::numeric(10,2) as price,
        stock_quantity,
        (stock_quantity > 0) as is_active
    from source
)

select * from cleaned
