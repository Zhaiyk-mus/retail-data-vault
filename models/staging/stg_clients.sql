-- Для каждой даты оставляем наибольший телефон. Остальные поля разрешают ничью.
with ranked as (
    select *,
        row_number() over (
            partition by client_id, load_date
            order by phone desc, city desc, registration_date desc
        ) as version_rank
    from {{ source('raw', 'raw_clients') }}
)
select {{ hk(['client_id']) }} as client_hk,
       client_id, phone, city, registration_date, load_date, record_source
from ranked where version_rank = 1
