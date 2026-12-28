# Сборка второго этапа

В dbt успешно собраны 24 модели и пройдены 28 тестов на полных данных за 14 дней. При повторной сборке наборы файлов Parquet совпали во всех 15 таблицах истории (хабы, связи, сателлиты и события владельцев). Staging и вычисляемые интервалы пересобираются. Проверен повтор полного периода. Сравнение поэтапной загрузки день за днём с полной пересборкой предстоит при приёмке всего проекта.

Тип | Имя | Результат
---|---|---
model | receipt_audit | success
model | stg_cards | success
model | stg_clients | success
model | stg_products | success
model | stg_receipt_lines | success
model | stg_receipts | success
model | stg_stores | success
test | not_null_receipt_audit_line_total | pass
test | not_null_receipt_audit_receipt_id | pass
test | receipt_amount | pass
test | unique_receipt_audit_receipt_id | pass
test | valid_key_stg_cards_card_hk__load_date | pass
test | valid_key_stg_clients_client_hk__load_date | pass
test | valid_key_stg_products_product_hk__load_date | pass
test | valid_key_stg_receipt_lines_receipt_id__line_no__load_date | pass
test | valid_key_stg_receipts_receipt_hk__load_date | pass
test | valid_key_stg_stores_store_hk__load_date | pass
model | card_owner_events | success
model | link_card_client | success
model | sat_card | success
model | dq_results | success
model | hub_client | success
model | sat_client | success
model | hub_product | success
model | sat_product | success
model | link_receipt_line | success
model | sat_receipt_line | success
model | hub_card | success
model | hub_receipt | success
model | link_receipt | success
model | sat_receipt | success
model | hub_store | success
model | sat_store | success
test | valid_key_card_owner_events_card_hk__load_date | pass
test | valid_key_link_card_client_card_client_hk | pass
test | valid_key_sat_card_card_hk__load_date | pass
test | valid_key_dq_results_load_date__check_name | pass
test | valid_key_hub_client_client_hk | pass
test | valid_key_sat_client_client_hk__load_date | pass
test | valid_key_hub_product_product_hk | pass
test | valid_key_sat_product_product_hk__load_date | pass
test | valid_key_link_receipt_line_receipt_line_hk | pass
test | valid_key_sat_receipt_line_receipt_line_hk__load_date | pass
test | valid_key_hub_card_card_hk | pass
test | valid_key_hub_receipt_receipt_hk | pass
test | valid_key_link_receipt_receipt_link_hk | pass
test | valid_key_sat_receipt_receipt_hk__load_date | pass
test | link_integrity | pass
test | valid_key_hub_store_store_hk | pass
test | valid_key_sat_store_store_hk__load_date | pass
model | eff_sat_card_client | success
test | valid_key_eff_sat_card_client_card_client_hk__load_date | pass
