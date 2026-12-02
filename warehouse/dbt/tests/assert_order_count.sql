with source_count as (
    select count(*) as records
    from {{ source('raw', 'orders') }}
),

fact_count as (
    select count(*) as records
    from {{ ref('fact_orders') }}
)

select
    s.records as source_records,
    f.records as fact_records
from source_count s
cross join fact_count f
where s.records <> f.records
