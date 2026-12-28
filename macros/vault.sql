{% macro hub(entity, model) %}
{% set key = entity ~ '_hk' %}
{% set id = entity ~ '_id' %}
with candidates as (
    select {{ key }}, {{ id }}, load_date, record_source from {{ ref(model) }}
    {% if entity == 'receipt' %}
    -- Номер может впервые прийти в позиции. Шапку и её атрибуты не придумываем.
    union all
    select receipt_hk, receipt_id, load_date, record_source from {{ ref('stg_receipt_lines') }}
    {% endif %}
    {% if entity == 'card' %}
    union all
    -- Карту впервые можем узнать из чека. Для покупки без карты выделен ключ -1.
    select card_hk, coalesce(card_id, -1), load_date, record_source from {{ ref('stg_receipts') }}
    {% endif %}
), incoming as (
    select {{ key }}, {{ id }}, min(load_date) as load_date,
           min(struct(load_date, if(record_source = 'src_receipt_lines', 1, 0) as priority, record_source)).record_source as record_source
    from candidates group by {{ key }}, {{ id }}
)
select * from incoming
{% endmacro %}

{% macro link(model, key, fields) %}
with incoming as (
    select {{ key }}, {{ fields | join(', ') }},
           min(load_date) as load_date, min(record_source) as record_source
    from {{ ref(model) }}
    group by {{ key }}, {{ fields | join(', ') }}
)
select * from incoming
{% endmacro %}

{# Пропажа — первое отсутствие ключа в следующем доступном полном срезе.
   Для чеков и их позиций отсутствие в новой поставке ничего не означает. #}
{% macro sat(model, key, fields, snapshot=false) %}
{% set attrs = fields | join(', ') %}
with base as (
    select {{ key }}, {{ attrs }}, load_date, record_source
    from {{ ref(model) }}
),
{% if snapshot %}
calendar as (
    select load_date, lead(load_date) over(order by load_date) as next_day
    from (select distinct load_date from base)
),
observed as (
    select *, lead(load_date) over(partition by {{ key }} order by load_date) as seen_again
    from base
),
events as (
    select *, false as is_deleted from base
    union all
    select {{ key }}, {{ attrs }}, c.next_day as load_date, record_source, true as is_deleted
    from observed o join calendar c on o.load_date = c.load_date
    where c.next_day is not null and (o.seen_again is null or o.seen_again > c.next_day)
),
{% set fields = fields + ['is_deleted'] %}
{% else %}
events as (select * from base),
{% endif %}
hashed as (
    select *, {{ hashdiff(fields) }} as hashdiff from events
),
compared as (
    select *, lag(hashdiff) over(partition by {{ key }} order by load_date) as previous_hash
    from hashed
),
incoming as (
    select {{ key }}, {{ fields | join(', ') }}, load_date, record_source, hashdiff
    from compared where previous_hash is null or hashdiff <> previous_hash
)
select * from incoming
{% endmacro %}
