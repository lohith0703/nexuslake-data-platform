select
    product_id,
    product_name,
    category,
    price as catalog_price,
    stock_quantity,
    supplier_id
from {{ ref('stg_products') }}
