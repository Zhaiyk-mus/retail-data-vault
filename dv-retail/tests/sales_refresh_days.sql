-- Небольшой контрольный набор для того же макроса, который выбирает партиции.
-- 1: позднее поступление, 2: появление карты, 3: без изменений, 4: переоценка.
with current_versions as (
    select date_add(date '2027-01-01', cast(id - 1 as int)) as sale_date,
           id as receipt_line_hk, 1 as receipt_version, 2 as line_version,
           1 as store_version, 1 as product_version, 4 as card_version,
           4 as owner_version, 1 as client_version
    from range(1, 5)
), previous_versions as (
    select sale_date, receipt_line_hk, receipt_version,
           if(receipt_line_hk = 4, 1, line_version) as line_version,
           store_version, product_version,
           if(receipt_line_hk = 2, null, card_version) as card_version,
           owner_version, client_version
    from current_versions where receipt_line_hk <> 1
), changed as (
    {{ affected_sales_days('current_versions', 'previous_versions') }}
), replay as (
    {{ affected_sales_days('current_versions', 'current_versions') }}
)
select 'days' as failed_check from changed
having array_sort(collect_set(day)) <> array('2027-01-01','2027-01-02','2027-01-04')
union all
select 'replay' as failed_check from replay
