select {{ hk(['product_id']) }} as product_hk, *
from {{ source('raw', 'raw_products') }}
