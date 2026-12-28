"""Проверка витрины по ежедневным срезам Raw на чистом 14-дневном наборе."""
from common import ROOT, session


# Независимый расчёт из исходных срезов, без таблиц PIT и ключей Vault.
REFERENCE = """
with cards as (
    select *, min(load_date) over (partition by card_id) first_seen
    from dv.raw_cards
), positions as (
    select *, row_number() over (
        partition by receipt_id, line_no order by load_date desc
    ) as row_num
    from dv.raw_receipt_lines
), tickets as (
    select *, to_date(receipt_ts) as sale_date from dv.raw_receipts
)
select h.sale_date, h.receipt_ts, h.receipt_id, l.line_no, h.receipt_type, h.original_receipt_id,
       h.store_id, s.store_name, s.city as store_city, s.format as store_format,
       l.product_id, p.product_name, p.product_group, l.quantity,
       l.amount_with_vat, l.amount_without_vat, l.cost,
       h.card_id, c.card_number, c.card_type, c.client_id, u.phone as client_phone,
       h.load_date as receipt_load_date, h.load_date > h.sale_date as is_late
from tickets h
join positions l on l.receipt_id=h.receipt_id and l.row_num=1
left join dv.raw_stores s on s.store_id=h.store_id and s.load_date=h.sale_date
left join dv.raw_products p on p.product_id=l.product_id and p.load_date=h.sale_date
left join cards c on c.card_id=h.card_id and c.load_date=greatest(h.sale_date,c.first_seen)
left join dv.raw_clients u on u.client_id=c.client_id and u.load_date=h.sale_date
"""


def verify(spark):
    report = ["# Витрина продаж · 1–14 января 2027 года", ""]
    errors = []

    def table(title, sql):
        df = spark.sql(sql)
        rows = df.collect()
        report.extend(["### " + title, "", " | ".join(df.columns), " | ".join(["---"] * len(df.columns))])
        report.extend(" | ".join(str(v) if v is not None else "—" for v in r) for r in rows)
        report.append("")
        return rows

    expected = spark.sql(REFERENCE).cache()
    actual = spark.table("dv.mart_sales_line").select(*expected.columns).cache()
    missing = expected.exceptAll(actual).count()
    extra = actual.exceptAll(expected).count()
    report.append(f"Сверка {len(expected.columns)} полей через exceptAll. Пропущено {missing}, лишних {extra}.\n")
    if missing or extra:
        errors.append("Расхождение между Raw и витриной")
    expected.unpersist()
    actual.unpersist()

    totals = table("Объём продаж и возвратов", """
        select count(*) as positions, count(distinct receipt_id) as receipts,
               count(distinct if(is_late, receipt_id, null)) as late_receipts,
               count(distinct if(receipt_type='Возврат', receipt_id, null)) as refunds,
               count(distinct sale_date) as days
        from dv.mart_sales_line
    """)
    if tuple(totals[0])[1:] != (83740, 2260, 1400, 14):
        errors.append("Объём расходится с контрольным прогоном")
    example = table("Чек 20270102-001 · карта появилась 4 января", """
        select sale_date, line_no, product_id, amount_with_vat, cost, line_version,
               card_id, card_version, client_id, client_phone
        from dv.mart_sales_line where receipt_id='20270102-001' order by line_no
    """)
    if len(example) != 3 or any(r.card_id != 60001 or r.client_id != 20001
                               or r.amount_with_vat != 500 or r.cost != 305 for r in example):
        errors.append("Расхождение по чеку 20270102-001")
    table("Переход карты и смена формата магазина", """
        select receipt_id, sale_date, card_id, client_id, client_phone, store_format
        from dv.mart_sales_line where line_no=1 and receipt_id in
        ('20270101-001','20270102-001-002','20270109-001','20270110-001')
        order by sale_date
    """)
    table("Два телефона одного клиента в разных покупках", """
        with changes as (
            select client_id from dv.mart_sales_line
            group by client_id having count(distinct client_phone)>1 order by client_id limit 1
        )
        select m.client_id, m.client_phone, min(m.sale_date) first_sale, max(m.sale_date) last_sale
        from dv.mart_sales_line m join changes c on m.client_id=c.client_id
        group by m.client_id,m.client_phone order by first_sale
    """)
    table("Итоги в тенге по дате покупки", """
        select sale_date, count(distinct receipt_id) receipts, count(*) positions,
               sum(if(receipt_type='Продажа',amount_with_vat,0)) sales,
               sum(if(receipt_type='Возврат',amount_with_vat,0)) refunds,
               sum(if(receipt_type='Возврат',-amount_with_vat,amount_with_vat)) net
        from dv.mart_sales_line group by sale_date order by sale_date
    """)
    report.append("Проверки пройдены." if not errors else "\n".join(errors))
    path = ROOT / "reports" / "sales.md"
    path.write_text("\n".join(report) + "\n", encoding="utf-8")
    print(path.read_text())
    if errors:
        raise SystemExit(1)


if __name__ == "__main__":
    with session() as spark:
        verify(spark)
