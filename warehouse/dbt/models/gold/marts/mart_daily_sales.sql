select
    order_day,
    count(*) as total_orders,
    count(distinct customer_id) as unique_customers,
    count_if(order_status = 'completed') as completed_orders,
    count_if(order_status = 'returned') as returned_orders,
    count_if(order_status = 'cancelled') as cancelled_orders,
    count_if(order_status = 'pending') as pending_orders,
    sum(order_amount) as gross_order_value,
    sum(completed_sales) as total_sales,
    sum(returned_amount) as returned_value,
    round(
        sum(completed_sales)
        / nullif(count_if(order_status = 'completed'), 0),
        2
    ) as average_order_value
from {{ ref('fact_orders') }}
group by order_day
