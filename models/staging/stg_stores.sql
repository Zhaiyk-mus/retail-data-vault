select {{ hk(['store_id']) }} as store_hk, *
from {{ source('raw', 'raw_stores') }}
