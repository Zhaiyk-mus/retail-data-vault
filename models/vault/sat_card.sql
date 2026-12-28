{{ config(unique_key=['card_hk', 'load_date']) }}
{{ sat('stg_cards', 'card_hk', ['card_number', 'card_type', 'status'], snapshot=true) }}
