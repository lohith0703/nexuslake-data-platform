select order_id, order_amount
from {{ ref('fact_orders') }}
where order_amount <= 0
   or order_amount is null
