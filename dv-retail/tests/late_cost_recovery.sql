-- 1: новая позиция из позднего чека. 2: переоценка старой позиции.
-- При блокировке первая ждёт, вторая сохраняет старую себестоимость.
with positions as (
    select * from values (1,5),(2,4),(2,5),(1,6),(2,6) as p(receipt_line_hk,load_date)
), before_repair as (
    select * from positions where load_date <= 5
), checks as (
    select * from values (5,5,'zero_cost',2),(5,6,'zero_cost',0)
    as q(load_date,evaluated_on,check_name,bad_rows)
), failed as (
    select * from checks where evaluated_on <= 5
), on_fifth as (
    {{ latest_accepted_cost('before_repair','failed') }}
), on_sixth as (
    {{ latest_accepted_cost('positions','checks') }}
)
select 'blocked' as failure from on_fifth
having count(*) <> 1 or count_if(receipt_line_hk = 2 and line_version = 4) <> 1
union all
select 'fixed' as failure from on_sixth
having count(*) <> 2 or count_if(line_version = 6) <> 2
