select {{ hk(['receipt_id']) }} as receipt_hk,
       {{ hk(['product_id']) }} as product_hk,
       {{ hk(['receipt_id', 'product_id', 'line_no']) }} as receipt_line_hk, *
from {{ source('raw', 'raw_receipt_lines') }}
