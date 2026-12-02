select
    c.region,
    c.state,
    count(distinct f.customer_id) as unique_customers,
    count(*) as total_orders,
    count_if(f.order_status = 'completed') as completed_orders,
    sum(f.completed_sales) as total_sales,
    sum(f.returned_amount) as returned_value
from {{ ref('fact_orders') }} f
join {{ ref('dim_customers') }} c
    on f.customer_id = c.customer_id
group by c.region, c.state
