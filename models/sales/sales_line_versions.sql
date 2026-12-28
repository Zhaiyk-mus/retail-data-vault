with line_versions as (
    {{ latest_accepted_cost(ref('sat_receipt_line'), ref('dq_staging')) }}
),
stores as ({{ periods('sat_store', 'store_hk') }}),
products as ({{ periods('sat_product', 'product_hk') }}),
context as (
    select t.receipt_hk, t.store_hk, t.card_hk, t.receipt_version, t.sale_date,
           s.load_date as store_version, t.card_version, t.owner_version,
           t.client_hk, t.client_version
    from {{ ref('bridge_receipt_client') }} t
    left join stores s on t.store_hk = s.store_hk and {{ active_on('s', 't.sale_date') }}
)
select t.*, l.receipt_line_hk, l.product_hk, l.line_no, v.line_version,
       p.load_date as product_version
from context t
join {{ ref('link_receipt_line') }} l on t.receipt_hk = l.receipt_hk
join line_versions v on v.receipt_line_hk = l.receipt_line_hk
left join products p on l.product_hk = p.product_hk and {{ active_on('p', 't.sale_date') }}
