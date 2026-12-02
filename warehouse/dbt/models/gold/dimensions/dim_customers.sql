select
    customer_id,
    concat(first_name, ' ', last_name) as customer_name,
    city,
    state,
    region,
    created_at
from {{ ref('stg_customers') }}
