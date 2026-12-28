{{ config(unique_key=['client_hk', 'load_date']) }}
{{ sat('stg_clients', 'client_hk', ['phone', 'city'], snapshot=true) }}
