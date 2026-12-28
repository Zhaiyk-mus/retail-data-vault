{{ config(unique_key=['receipt_line_hk']) }}
{{ link('stg_receipt_lines', 'receipt_line_hk', ['receipt_hk', 'product_hk', 'line_no']) }}
