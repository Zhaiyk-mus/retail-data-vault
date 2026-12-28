{% test valid_key(model, columns) %}
select {{ columns | join(', ') }}
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% for col in columns %}
   or {{ col }} is null
{% endfor %}
{% endtest %}
