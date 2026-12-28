with calendar as ({{ sales_calendar() }}),
history as ({{ periods('sat_client', 'client_hk') }})
select d.sale_date, s.client_hk, s.load_date as client_version, s.phone
from calendar d join history s on {{ active_on('s', 'd.sale_date') }}
