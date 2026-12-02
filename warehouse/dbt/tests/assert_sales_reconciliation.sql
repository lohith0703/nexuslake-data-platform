with fact_total as (
    select coalesce(sum(completed_sales), 0) as amount
    from {{ ref('fact_orders') }}
),

mart_total as (
    select coalesce(sum(total_sales), 0) as amount
    from {{ ref('mart_daily_sales') }}
)

select
    f.amount as fact_amount,
    m.amount as mart_amount
from fact_total f
cross join mart_total m
where f.amount <> m.amount
