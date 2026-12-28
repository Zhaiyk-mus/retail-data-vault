-- История поступает из Spark и артефактов dbt. Старая ошибка остаётся видимой.
select *, row_number() over (
    partition by load_date, check_name order by evaluated_on desc, checked_at desc
) = 1 as is_current
from {{ source('quality', 'dq_events') }}
