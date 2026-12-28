{{ config(materialized='table') }}
-- Границы включительные. Следующее событие может закрыть ещё активную связь.
with periods as (
    select *, lead(load_date) over (partition by card_hk order by load_date) as next_event
    from {{ ref('card_owner_events') }}
)
select card_client_hk, card_hk, client_hk, load_date as valid_from,
       date_sub(next_event, 1) as valid_to, load_date, record_source
from periods
where not is_deleted
