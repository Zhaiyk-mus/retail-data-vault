{{ config(unique_key=['receipt_link_hk']) }}
{{ link('stg_receipts', 'receipt_link_hk', ['receipt_hk', 'store_hk', 'card_hk']) }}
