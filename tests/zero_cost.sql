{{ config(severity='error', fail_calc='coalesce(sum(bad_rows), 0)') }}
select load_date, max_by(bad_rows, evaluated_on) as bad_rows
from {{ ref('dq_staging') }}
where check_name = 'zero_cost'
group by load_date
having max_by(bad_rows, evaluated_on) > 0
