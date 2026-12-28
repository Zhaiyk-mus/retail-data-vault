{{ config(unique_key=['receipt_hk', 'load_date']) }}
{{ sat('stg_receipts', 'receipt_hk',
       ['receipt_ts', 'receipt_type', 'original_receipt_id', 'cashier_id', 'payment_method', 'total_amount']) }}
