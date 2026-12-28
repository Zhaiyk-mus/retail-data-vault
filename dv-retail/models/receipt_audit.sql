-- Пересланная после переоценки строка заменяет предыдущую в расчёте суммы.
with versions as (
    select receipt_id, line_no, amount_with_vat,
           row_number() over (
               partition by receipt_id, line_no order by load_date desc
           ) as version_rank
    from {{ source('raw', 'raw_receipt_lines') }}
),
totals as (
    select receipt_id, count(*) as line_count, sum(amount_with_vat) as line_total
    from versions
    where version_rank = 1
    group by receipt_id
)
select h.receipt_id, h.card_id, to_date(h.receipt_ts) as sale_date,
       h.load_date, h.total_amount, t.line_count, t.line_total
from {{ source('raw', 'raw_receipts') }} h
left join totals t on h.receipt_id = t.receipt_id
