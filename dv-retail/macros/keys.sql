{% macro hk(fields) -%}
md5(concat_ws('||',
    {% for field in fields -%}
    coalesce(nullif(upper(trim(cast({{ field }} as string))), ''), '-1'){{ ", " if not loop.last }}
    {%- endfor %}))
{%- endmacro %}

{% macro hashdiff(fields) -%}
md5(concat_ws('||',
    {% for field in fields -%}
    coalesce(cast({{ field }} as string), ''){{ ", " if not loop.last }}
    {%- endfor %}))
{%- endmacro %}
