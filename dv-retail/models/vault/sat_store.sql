{{ config(unique_key=['store_hk', 'load_date']) }}
{{ sat('stg_stores', 'store_hk',
       ['store_name', 'city', 'format', 'opening_time', 'closing_time'], snapshot=true) }}
