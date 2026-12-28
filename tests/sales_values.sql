select receipt_id, line_no
from {{ ref('mart_sales_line') }}
where quantity <= 0 or amount_with_vat <= 0 or amount_without_vat <= 0
   or amount_with_vat is null or amount_without_vat is null or quantity is null
   or is_late <> (receipt_load_date > sale_date)
   or store_format is null or product_group is null
   or (card_id is null and (client_phone is not null or card_number is not null))
