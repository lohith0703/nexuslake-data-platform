select
    product_id,
    trim(product_name) as product_name,
    trim(category) as category,
    price,
    stock_quantity,
    supplier_id,
    _batch_id as batch_id,
    _ingested_at as ingested_at
from {{ source('raw', 'products') }}
