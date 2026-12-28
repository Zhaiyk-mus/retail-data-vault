{{ config(materialized='sales_by_day') }}
-- Время, магазин, товар и владелец относятся ко дню покупки.
-- Себестоимость соответствует последней известной версии позиции.
select v.sale_date, r.receipt_ts, h.receipt_id, v.line_no,
       r.receipt_type, r.original_receipt_id,
       hs.store_id, s.store_name, s.city as store_city, s.format as store_format,
       hp.product_id, p.product_name, p.product_group,
       l.quantity, l.amount_with_vat, l.amount_without_vat, l.cost,
       nullif(hc.card_id, -1) as card_id, c.card_number, c.card_type,
       u.client_id, cl.phone as client_phone,
       h.load_date as receipt_load_date, h.load_date > v.sale_date as is_late,
       v.receipt_line_hk, v.receipt_version, v.line_version, v.store_version,
       v.product_version, v.card_version, v.owner_version, v.client_version
from {{ ref('sales_line_versions') }} v
join {{ ref('hub_receipt') }} h on h.receipt_hk = v.receipt_hk
join {{ ref('sat_receipt') }} r on r.receipt_hk = v.receipt_hk and r.load_date = v.receipt_version
join {{ ref('sat_receipt_line') }} l on l.receipt_line_hk = v.receipt_line_hk and l.load_date = v.line_version
left join {{ ref('hub_store') }} hs on hs.store_hk = v.store_hk
left join {{ ref('sat_store') }} s on s.store_hk = v.store_hk and s.load_date = v.store_version
left join {{ ref('hub_product') }} hp on hp.product_hk = v.product_hk
left join {{ ref('sat_product') }} p on p.product_hk = v.product_hk and p.load_date = v.product_version
left join {{ ref('hub_card') }} hc on hc.card_hk = v.card_hk
left join {{ ref('pit_card') }} c on c.card_hk = v.card_hk and c.sale_date = v.sale_date
left join {{ ref('hub_client') }} u on u.client_hk = v.client_hk
left join {{ ref('pit_client') }} cl on cl.client_hk = v.client_hk and cl.sale_date = v.sale_date
where v.sale_date in ({{ eligible_days() }})
