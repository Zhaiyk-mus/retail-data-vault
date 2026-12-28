-- Версии позиций и шапки проверяем по факту поступления.
-- Для ошибочной поставки ищем первый день, когда порог снова соблюдён.
with days as (
    select distinct load_date from {{ ref('stg_stores') }}
), clients as (
    select load_date, count(*) - count(distinct client_id) as n
    from {{ source('raw','raw_clients') }} group by load_date
), lines as (
    select load_date, receipt_id, line_no, cost, quantity
    from {{ ref('stg_receipt_lines') }}
), issues as (
    select l.load_date, count(*) as n, count_if(cost = 0) as zeros,
           count_if(quantity <= 0) as qty, count_if(r.receipt_id is null) as missing
    from lines l left join {{ ref('stg_receipts') }} r on l.receipt_id = r.receipt_id
    group by l.load_date
), fixes as (
    select l.load_date, l.receipt_id, l.line_no, min(f.load_date) as fixed_on
    from lines l join lines f on l.receipt_id = f.receipt_id and l.line_no = f.line_no
        and l.load_date < f.load_date and f.cost > 0
    where l.cost = 0
    group by l.load_date, l.receipt_id, l.line_no
), recovered as (
    select i.load_date, d.load_date as evaluated_on, i.zeros - count(f.fixed_on) as remaining
    from issues i join days d on d.load_date > i.load_date
    join fixes f on i.load_date = f.load_date and f.fixed_on <= d.load_date
    where i.zeros > i.n * 0.5
    group by i.load_date, d.load_date, i.zeros, i.n
    having i.zeros - count(f.fixed_on) <= i.n * 0.5
), cards as (
    select card_id, min(load_date) as first_seen from {{ ref('stg_cards') }} group by card_id
), receipts as (
    select a.load_date,
        count_if(abs(a.total_amount - a.line_total) > 1 or a.line_total is null) as mismatch,
        count_if(a.card_id is not null and
            (c.first_seen > date_add(a.sale_date, 3)
             or (c.first_seen is null and (last_day >= date_add(a.sale_date, 3)
                                     or last_day >= date '2027-01-14')))) as unknown
    from {{ ref('receipt_audit') }} a left join cards c on c.card_id = a.card_id
    cross join (select max(load_date) last_day from days)
    group by a.load_date
), initial as (
    select d.load_date, d.load_date as evaluated_on, c.n as duplicates,
           if(i.zeros > i.n * 0.5, i.zeros, 0) as zeros,
           i.missing, i.qty, r.mismatch, r.unknown
    from days d join clients c using(load_date) join issues i using(load_date)
    join receipts r using(load_date)
)
select load_date, evaluated_on, stack(6,
    'client_unique', duplicates, 'zero_cost', zeros, 'receipt_exists', missing,
    'positive_quantity', qty, 'receipt_amount', mismatch, 'card_delay', unknown
) as (check_name, bad_rows)
from initial
union all
select load_date, min(evaluated_on), 'zero_cost', cast(0 as bigint)
from recovered group by load_date
