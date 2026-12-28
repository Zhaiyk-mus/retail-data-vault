{# Состояние поставки уже вычислено в dq_staging до сборки указателей.
   Даже если чек продан вчера, ошибочную оценку сегодняшней поставки
   нельзя использовать. У ранее известной позиции останется старая версия. #}
{% macro held_cost_days(checks) %}
    select load_date from {{ checks }}
    where check_name = 'zero_cost'
    group by load_date
    having max_by(bad_rows, evaluated_on) > 0
{% endmacro %}

{% macro latest_accepted_cost(lines, checks) %}
    select receipt_line_hk, max(load_date) as line_version
    from {{ lines }}
    where load_date not in ({{ held_cost_days(checks) }})
    group by receipt_line_hk
{% endmacro %}
