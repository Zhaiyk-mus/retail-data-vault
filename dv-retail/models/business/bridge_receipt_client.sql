-- Один чек, включая анонимные покупки. PIT разрешает поздние карты.
with latest as (
    select receipt_hk, max(load_date) as receipt_version
    from {{ ref('sat_receipt') }} group by receipt_hk
), tickets as (
    select l.receipt_hk, h.receipt_id, l.store_hk, l.card_hk,
           v.receipt_version, to_date(r.receipt_ts) as sale_date
    from {{ ref('link_receipt') }} l
    join {{ ref('hub_receipt') }} h on h.receipt_hk=l.receipt_hk
    join latest v on v.receipt_hk=l.receipt_hk
    join {{ ref('sat_receipt') }} r on r.receipt_hk=v.receipt_hk and r.load_date=v.receipt_version
)
select t.*, nullif(k.card_id,-1) as card_id, c.card_version, c.owner_version,
       c.client_hk, u.client_id, p.client_version,
       case when k.card_id=-1 then 'no_card'
            when u.client_id is null then 'unresolved'
            when c.owner_version>t.sale_date then 'first_known'
            else 'as_of' end as resolution
from tickets t
left join {{ ref('hub_card') }} k on k.card_hk=t.card_hk
left join {{ ref('pit_card') }} c on c.card_hk=t.card_hk and c.sale_date=t.sale_date
left join {{ ref('hub_client') }} u on u.client_hk=c.client_hk
left join {{ ref('pit_client') }} p on p.client_hk=c.client_hk and p.sale_date=t.sale_date
