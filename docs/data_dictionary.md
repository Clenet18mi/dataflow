# Data Dictionary — Gold Layer (Marts)

## `mart_orders_daily`
Granularity: Day x Country x Payment Method x Status

| Column | Type | Description |
|---|---|---|
| `order_date` | DATE | Date of order creation |
| `shipping_country` | VARCHAR | ISO 2-letter country code |
| `country_name` | VARCHAR | Full country name |
| `continent` | VARCHAR | Continent of the country |
| `status` | VARCHAR | Order status (delivered, cancelled, etc.) |
| `payment_method` | VARCHAR | Method used for payment |
| `total_orders` | INT | Count of unique orders |
| `unique_customers` | INT | Count of unique customers |
| `gross_revenue` | NUMERIC | Total revenue including all orders |
| `net_revenue` | NUMERIC | Revenue from 'delivered' orders only |
| `avg_order_value` | NUMERIC | Average amount per order |

## `mart_funnel_conversion`
Granularity: Day x Device x Acquisition Source

| Column | Type | Description |
|---|---|---|
| `session_date` | DATE | Date of session start |
| `device_type` | VARCHAR | mobile, desktop, tablet |
| `acquisition_source` | VARCHAR | SEO, SEM, Email, Direct |
| `total_sessions` | INT | Count of unique sessions |
| `converted_sessions` | INT | Count of sessions that resulted in an order |
| `conversion_rate` | FLOAT | Ratio of converted sessions to total sessions |
