select {{ hk(['card_id']) }} as card_hk,
       {{ hk(['client_id']) }} as client_hk,
       {{ hk(['card_id', 'client_id']) }} as card_client_hk, *
from {{ source('raw', 'raw_cards') }}
