select
    order_id,
    customer_id,
    product_id,
    quantity,
    unit_price,
    total_amount,
    lower(trim(order_status)) as order_status,
    lower(trim(payment_method)) as payment_method,
    order_date,
    cast(order_date as date) as order_day,
    updated_at,
    _batch_id as batch_id,
    _ingested_at as ingested_at
from {{ source('raw', 'orders') }}
