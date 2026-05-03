-- dbt/models/staging/stg_products.sql

with source as (
    select * from {{ source('bronze', 'raw_products') }}
),

cleaned as (
    select
        product_id,
        trim(name) as product_name,
        trim(category) as category,
        trim(subcategory) as subcategory,
        price::numeric(10,2) as price,
        stock_quantity::int as stock_quantity,
        supplier_id,
        created_at::timestamp as created_at,
        _ingested_at,
        _run_id
    from source
    where product_id is not null
)

select * from cleaned
