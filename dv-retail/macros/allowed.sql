{% macro eligible_days() %}
    select load_date from {{ ref('dq_results') }}
    where is_current
    group by load_date
    having count_if(severity = 'error' and status <> 'pass') = 0
       and count_if(layer = 'raw') = 3 and count_if(layer = 'staging') = 6
{% endmacro %}
