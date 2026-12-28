{# В собственной материализации проверяем и порядок полей INSERT OVERWRITE. #}
{% macro verify_sales_contract(query) %}
  {% if config.get('contract').enforced %}
    {% set fields = run_query('describe query ' ~ query) %}
    {% set expected = [] %}
    {% set actual = [] %}
    {% for col in model.columns.values() %}
      {% do expected.append(col.name ~ ' ' ~ col.data_type) %}
    {% endfor %}
    {% for col in fields.rows %}
      {% do actual.append(col[0] ~ ' ' ~ col[1]) %}
    {% endfor %}
    {% if actual != expected %}
      {{ exceptions.raise_compiler_error('Контракт mart_sales_line нарушен. Ожидалось ' ~ expected ~ '. Получено ' ~ actual) }}
    {% endif %}
  {% endif %}
{% endmacro %}
