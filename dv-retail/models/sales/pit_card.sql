with calendar as ({{ sales_calendar() }}),
history as ({{ periods('sat_card', 'card_hk') }}),
owners as (
    select l.card_hk, l.client_hk, e.valid_from, e.valid_to,
           row_number() over(partition by l.card_hk order by e.valid_from) as n
    from {{ ref('eff_sat_card_client') }} e
    join {{ ref('link_card_client') }} l on l.card_client_hk = e.card_client_hk
)
select d.sale_date, s.card_hk, s.load_date as card_version,
       s.card_number, s.card_type, o.client_hk, o.valid_from as owner_version
from calendar d
join history s on {{ active_on('s', 'd.sale_date') }}
left join owners o on s.card_hk = o.card_hk
    and (o.valid_from <= d.sale_date or (o.n = 1 and s.load_date > d.sale_date))
    and (o.valid_to is null or d.sale_date <= o.valid_to)
