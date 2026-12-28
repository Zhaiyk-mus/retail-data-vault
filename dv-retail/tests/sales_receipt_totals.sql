with totals as (
    select receipt_id, count(*) as positions, sum(amount_with_vat) as amount
    from {{ ref('mart_sales_line') }} group by receipt_id
), allowed as (
    select * from {{ ref('receipt_audit') }} where sale_date in ({{ eligible_days() }})
      and load_date not in ({{ held_cost_days(ref('dq_staging')) }})
)
select coalesce(t.receipt_id, h.receipt_id) as receipt_id
from totals t full outer join allowed h on t.receipt_id = h.receipt_id
where t.receipt_id is null or h.receipt_id is null
   or t.positions <> h.line_count or t.amount <> h.line_total
