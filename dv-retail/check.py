"""Сверка после загрузки всех 14 дней без дефектов."""
from common import ROOT, SOURCES, session


def verify(spark):
    results = ["# Контрольный прогон за 1–14 января 2027", "",
               "Проверка | Фактическое значение | Ожидаемое",
               "---|---:|---:"]
    errors = []

    def check(label, actual, expected):
        results.append(f"{label} | {actual} | {expected}")
        if actual != expected:
            errors.append(label)

    for name in SOURCES:
        spark.table("dv.raw_" + name).createOrReplaceTempView(name)

    for name, key, count in [("stores", "store_id", 20), ("products", "product_id", 2000),
                             ("clients", "client_id", 50000), ("cards", "card_id", 60000)]:
        per_day = spark.sql(f"""
            select load_date, count(*) n, count(distinct {key}) keys_count
            from {name} group by load_date
        """).collect()
        valid = 0
        for row in per_day:
            expected = count + int(name == "cards" and row.load_date.day >= 4)
            valid += row.n == expected == row.keys_count
        check(f"Полные срезы {name} с уникальными ID", valid, 14)

    def scalar(label, query, expected):
        check(label, spark.sql(query).first()[0], expected)

    for name, key, field, expected in [
        ("stores", "store_id", "format", 1), ("products", "product_id", "product_group", 260),
        ("clients", "client_id", "phone", 3250), ("cards", "card_id", "client_id", 1),
        ("cards", "card_id", "status", 1),
    ]:
        scalar(f"Смены {name}.{field}", f"""
            select count(*) from (
                select {field}, lag({field}) over(partition by {key} order by load_date) prior_value
                from {name}
            ) where {field} <> prior_value
        """, expected)

    daily = spark.sql("""
        select load_date, count(*) n, count(distinct store_id) shops,
               count_if(to_date(receipt_ts) < load_date) late,
               count_if(receipt_type='Возврат') refunds
        from receipts group by load_date order by load_date
    """).collect()
    check("Поступившие чеки", sum(r.n for r in daily), 83740)
    check("Дни с 20 магазинами", sum(r.shops == 20 for r in daily), 14)
    check("Поздние чеки", sum(r.late for r in daily), 2260)
    scalar("Различные ID чеков", "select count(distinct receipt_id) from receipts", 83740)
    scalar("Возвраты с исходной продажей", """
        select count(*) from receipts r join receipts s on r.original_receipt_id=s.receipt_id
        where r.receipt_type='Возврат' and s.receipt_type='Продажа'
          and r.total_amount=s.total_amount and r.receipt_ts>s.receipt_ts
    """, 1400)
    scalar("Чеки вне часов работы", """
        select count(*) from receipts where hour(receipt_ts) not between 8 and 21
    """, 0)
    scalar("Строки без чека", """
        select count(*) from receipt_lines left anti join receipts using(receipt_id)
    """, 0)
    scalar("Дубли позиций в одной поставке", """
        select count(*) from (
          select receipt_id,line_no,load_date from receipt_lines group by 1,2,3 having count(*)>1
        )
    """, 0)
    scalar("Чеки с ошибкой суммы или числа позиций", """
        with first_load as (
          select h.receipt_id, h.total_amount, sum(l.amount_with_vat) amount, count(l.line_no) n
          from receipts h left join receipt_lines l
          on h.receipt_id=l.receipt_id and h.load_date=l.load_date
          group by h.receipt_id,h.total_amount
        ) select count(*) from first_load where n not between 3 and 5 or amount<>total_amount
    """, 0)
    scalar("Дни с повторной отправкой себестоимости", """
        select count(distinct l.load_date) from receipt_lines l join receipts h using(receipt_id)
        where l.load_date>h.load_date and day(l.load_date) in (7,14)
    """, 2)
    scalar("Задержка карты 60001 в днях", """
        select datediff(min(c.load_date), min(to_date(r.receipt_ts)))
        from receipts r join cards c using(card_id)
        where r.receipt_id='20270102-001' and r.card_id=60001 and r.total_amount=1500
    """, 2)
    results += ["", "Дата | Чеки | Из них поздние | Возвраты | Строки с учётом переоценок",
                "---|---:|---:|---:|---:"]
    positions = {r.load_date: r.n for r in spark.sql(
        "select load_date,count(*) n from receipt_lines group by load_date").collect()}
    for r in daily:
        results.append(f"{r.load_date} | {r.n} | {r.late} | {r.refunds} | {positions[r.load_date]}")
    sample = spark.sql("""
        select l.load_date,l.line_no,l.product_id,l.quantity,l.amount_with_vat,l.cost
        from receipt_lines l where l.receipt_id='20270102-001'
        order by l.load_date,l.line_no
    """).collect()
    results += ["", "### Чек 20270102-001 по карте 60001", "",
                "Строки первой поставки и переоценки показаны отдельно. "
                "При сверке суммы каждую позицию учитываем один раз.", "",
                "Поставка | Строка | Товар | Количество | С НДС, ₸ | Себестоимость, ₸",
                "---|---:|---:|---:|---:|---:"]
    for row in sample:
        results.append(" | ".join(map(str, row)))
    results += ["", "Ошибки: " + ", ".join(errors) if errors else "Все проверки пройдены."]
    report = "\n".join(results) + "\n"
    print(report)
    (ROOT / "reports").mkdir(exist_ok=True)
    (ROOT / "reports" / "check.md").write_text(report, encoding="utf-8")
    if errors:
        raise SystemExit(1)


if __name__ == "__main__":
    with session() as spark:
        verify(spark)
