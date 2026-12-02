with customer_metrics as (
    select
        c.customer_id,
        c.region,
        count(f.order_id) as total_orders,
        coalesce(count_if(f.order_status = 'completed'), 0)
            as completed_orders,
        coalesce(sum(f.completed_sales), 0) as lifetime_sales,
        max(
            case when f.order_status = 'completed'
                then f.order_day end
        ) as last_purchase_date
    from {{ ref('dim_customers') }} c
    left join {{ ref('fact_orders') }} f
        on c.customer_id = f.customer_id
    group by c.customer_id, c.region
)

select
    *,
    case
        when completed_orders = 0 then 'No Purchase'
        when lifetime_sales >= 10000 then 'High Value'
        when completed_orders >= 5 then 'Loyal'
        when completed_orders >= 2 then 'Repeat'
        else 'One-Time'
    end as customer_segment
from customer_metrics
