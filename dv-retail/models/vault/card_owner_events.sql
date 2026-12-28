{{ config(unique_key=['card_hk', 'load_date']) }}
-- История событий владения хранится отдельно от вычисленных интервалов.
{{ sat('stg_cards', 'card_hk', ['card_client_hk', 'client_hk'], snapshot=true) }}
