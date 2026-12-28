select {{ hk(['receipt_id']) }} as receipt_hk,
       {{ hk(['store_id']) }} as store_hk,
       {{ hk(['card_id']) }} as card_hk,
       {{ hk(['receipt_id', 'store_id', 'card_id']) }} as receipt_link_hk,
       to_date(receipt_ts) as sale_date, *
from {{ source('raw', 'raw_receipts') }}
