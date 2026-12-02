select
    p.product_id,
    p.product_name,
    p.category,
    count(*) as total_orders,
    count_if(f.order_status = 'completed') as completed_orders,
    sum(
        case when f.order_status = 'completed'
            then f.quantity else 0 end
    ) as units_sold,
    sum(f.completed_sales) as total_sales,
    sum(f.returned_amount) as returned_value
from {{ ref('fact_orders') }} f
join {{ ref('dim_products') }} p
    on f.product_id = p.product_id
group by p.product_id, p.product_name, p.category
