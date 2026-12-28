{{ config(unique_key=['receipt_line_hk', 'load_date']) }}
{{ sat('stg_receipt_lines', 'receipt_line_hk',
       ['quantity', 'amount_with_vat', 'amount_without_vat', 'cost']) }}
