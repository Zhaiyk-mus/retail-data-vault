-- Независимая сверка с полными срезами источника.
with cards as (
    select *, min(load_date) over(partition by card_id) as first_seen
    from {{ source('raw','raw_cards') }}
), expected as (
    select h.receipt_id, h.card_id, c.client_id
    from {{ source('raw','raw_receipts') }} h
    left join cards c on c.card_id=h.card_id
       and c.load_date=greatest(to_date(h.receipt_ts),c.first_seen)
)
select coalesce(e.receipt_id,b.receipt_id) as receipt_id
from expected e full join {{ ref('bridge_receipt_client') }} b on e.receipt_id=b.receipt_id
where e.receipt_id is null or b.receipt_id is null
   or not (e.card_id <=> b.card_id) or not (e.client_id <=> b.client_id)
