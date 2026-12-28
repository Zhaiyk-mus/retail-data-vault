{% macro affected_sales_days(versions, target, rebuild=false) %}
    {% set fields = 'sale_date, receipt_line_hk, receipt_version, line_version, store_version, product_version, card_version, owner_version, client_version' %}
        select distinct cast(sale_date as string) as day from (
            select {{ fields }} from {{ versions }}
            {% if not rebuild %}
            except
            select {{ fields }} from {{ target }}
            {% endif %}
        ) changed order by day
{% endmacro %}

{% materialization sales_by_day, adapter='spark' %}
    {% set target = this.incorporate(type='table') %}
    {% set versions = '(select * from ' ~ ref('sales_line_versions') ~ ' where sale_date in (' ~ eligible_days() ~ '))' %}
    {% do verify_sales_contract(sql) %}
    {% call statement('main') %}
        create table if not exists {{ target }} using iceberg partitioned by (sale_date)
        as select * from ({{ sql }}) empty_schema where false
    {% endcall %}
    {% do verify_sales_contract('select * from ' ~ target) %}
    {# EXCEPT считает NULL равными. В Vault ключи позиций только добавляются. #}
    {% set days = run_query(affected_sales_days(versions, target, flags.FULL_REFRESH)).columns[0].values() %}
    {% do log('mart_sales_line: ' ~ (days | join(', ') if days else 'нет изменений'), info=true) %}
    {% if days %}
        {% do run_query("set spark.sql.sources.partitionOverwriteMode=dynamic") %}
        {% call statement('replace_days') %}
            insert overwrite table {{ target }}
            select * from ({{ sql }}) rebuilt
            where sale_date in (date '{{ days | join("', date '") }}')
        {% endcall %}
    {% endif %}
    {{ return({'relations': [target]}) }}
{% endmaterialization %}
