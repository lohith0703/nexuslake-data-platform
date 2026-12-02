select
    order_id,
    customer_id,
    product_id,
    order_day,
    order_date,
    updated_at,
    quantity,
    unit_price,
    total_amount as order_amount,
    order_status,
    payment_method,
    case
        when order_status = 'completed' then total_amount
        else 0
    end as completed_sales,
    case
        when order_status = 'returned' then total_amount
        else 0
    end as returned_amount,
    case
        when order_status = 'cancelled' then total_amount
        else 0
    end as cancelled_amount,
    batch_id
from {{ ref('stg_orders') }}
