{# Spark с Hadoop-каталогом может вернуть пустой SHOW TABLES в режиме session.
   Создание таблицы и поиск старых ключей поэтому выполняет сам Iceberg. #}
{% materialization vault_append, adapter='spark' %}
    {% set keys = config.require('unique_key') %}
    {% set target = this.incorporate(type='table') %}
    {% call statement('main') %}
        create table if not exists {{ target }} using iceberg as
        select * from ({{ sql }}) empty_schema where false
    {% endcall %}
    {% call statement('append_rows') %}
        insert into {{ target }}
        select incoming_rows.* from ({{ sql }}) incoming_rows
        left anti join {{ target }} saved
          on {% for key in keys %}
             incoming_rows.{{ key }} = saved.{{ key }}{{ " and" if not loop.last }}
          {% endfor %}
    {% endcall %}
    {{ return({'relations': [target]}) }}
{% endmaterialization %}
