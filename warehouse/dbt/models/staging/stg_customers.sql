select
    customer_id,
    trim(first_name) as first_name,
    trim(last_name) as last_name,
    lower(trim(email)) as email,
    trim(city) as city,
    trim(state) as state,
    trim(region) as region,
    created_at,
    _batch_id as batch_id,
    _ingested_at as ingested_at
from {{ source('raw', 'customers') }}
