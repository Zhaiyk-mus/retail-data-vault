{# Календарь охватывает и ранние продажи из опоздавших чеков. #}
{% macro sales_calendar() %}
select explode(sequence(first_day, last_day)) as sale_date
from (
    select least(min(to_date(receipt_ts)), (select min(load_date) from {{ source('raw','raw_stores') }})) as first_day,
           greatest(max(load_date), (select max(load_date) from {{ source('raw','raw_stores') }})) as last_day
    from {{ ref('sat_receipt') }}
)
{% endmacro %}

{# У каждой версии правая граница исключительная. Первая версия заполняет
   только даты до первого появления объекта. Удалённые периоды остаются разрывами. #}
{% macro periods(model, key) %}
select *, lag(load_date) over(partition by {{ key }} order by load_date) as prev_date,
          lead(load_date) over(partition by {{ key }} order by load_date) as next_date
from {{ ref(model) }}
{% endmacro %}

{% macro active_on(alias, day) %}
({{ alias }}.prev_date is null or {{ alias }}.load_date <= {{ day }})
and ({{ alias }}.next_date is null or {{ day }} < {{ alias }}.next_date)
and not {{ alias }}.is_deleted
{% endmacro %}
