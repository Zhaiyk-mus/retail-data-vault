{{ config(unique_key=['product_hk', 'load_date']) }}
{{ sat('stg_products', 'product_hk', ['product_name', 'product_group', 'vat_rate_pct'], snapshot=true) }}
