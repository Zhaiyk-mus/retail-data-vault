select l.receipt_link_hk as broken_link
from {{ ref('link_receipt') }} l
left join {{ ref('hub_store') }} s on l.store_hk = s.store_hk
left join {{ ref('hub_receipt') }} r on l.receipt_hk = r.receipt_hk
left join {{ ref('hub_card') }} c on l.card_hk = c.card_hk
where s.store_hk is null or r.receipt_hk is null or c.card_hk is null
union all
select l.receipt_line_hk
from {{ ref('link_receipt_line') }} l
left join {{ ref('hub_receipt') }} r on l.receipt_hk = r.receipt_hk
left join {{ ref('hub_product') }} p on l.product_hk = p.product_hk
where r.receipt_hk is null or p.product_hk is null
union all
select l.card_client_hk
from {{ ref('link_card_client') }} l
left join {{ ref('hub_card') }} c on l.card_hk = c.card_hk
left join {{ ref('hub_client') }} p on l.client_hk = p.client_hk
where c.card_hk is null or p.client_hk is null
