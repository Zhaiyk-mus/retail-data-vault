"""Контрольные примеры на чистых данных за 1–14 января."""
from datetime import date
from decimal import Decimal

from common import ROOT, session


def verify(spark):
    report = ["# Проверка Raw Vault · 1–14 января 2027", ""]
    errors = []

    def compare(title, query, expected):
        result = spark.sql(query)
        rows = [tuple(row) for row in result.collect()]
        report.extend([f"### {title}", "", " | ".join(result.columns),
                       " | ".join(["---"] * len(result.columns))])
        for row in rows:
            report.append(" | ".join("открыт" if v is None else str(v) for v in row))
        report.append("")
        if rows != expected:
            errors.append(f"{title}: получили {rows!r}, ожидаем {expected!r}")

    def jan(number):
        return date(2027, 1, number)

    compare("Карта 60001 и покупка", """
        select r.receipt_id, c.card_id, c.load_date first_reference,
               min(s.load_date) first_card_snapshot, h.total_amount
        from dv.hub_receipt r
        join dv.link_receipt l using(receipt_hk)
        join dv.hub_card c using(card_hk)
        join dv.sat_card s using(card_hk)
        join dv.sat_receipt h using(receipt_hk)
        where r.receipt_id='20270102-001'
        group by r.receipt_id, c.card_id, c.load_date, h.total_amount
    """, [("20270102-001", 60001, jan(2), jan(4), Decimal("1500.00"))])
    compare("История первой позиции чека", """
        select l.line_no, s.load_date, s.amount_with_vat, s.cost
        from dv.hub_receipt r join dv.link_receipt_line l using(receipt_hk)
        join dv.sat_receipt_line s using(receipt_line_hk)
        where r.receipt_id='20270102-001' and l.line_no=1 order by s.load_date
    """, [(1, jan(2), 500, 300), (1, jan(7), 500, 305)])
    compare("Владельцы карты 1", """
        select h.card_id, p.client_id, e.valid_from, e.valid_to
        from dv.eff_sat_card_client e
        join dv.hub_card h using(card_hk) join dv.hub_client p using(client_hk)
        where h.card_id=1 order by valid_from
    """, [(1, 1, jan(1), jan(1)), (1, 2, jan(2), None)])
    compare("Телефон клиента 1 и удаление клиента 50000", """
        select h.client_id, s.load_date, s.phone, s.is_deleted
        from dv.sat_client s join dv.hub_client h using(client_hk)
        where client_id in (1,50000) order by client_id,s.load_date
    """, [(1, jan(1), "TEL-000001-1", False), (1, jan(2), "TEL-000001-2", False),
          (50000, jan(1), "TEL-050000-1", False), (50000, jan(2), "TEL-050000-1", True)])
    compare("Поздние чеки в сателлите", """
        select datediff(load_date, to_date(receipt_ts)) days_late, count(*) receipts
        from dv.sat_receipt group by 1 order by 1
    """, [(0, 81480), (1, 1300), (2, 960)])
    compare("Количество версий по объектам", """
        select (select count(*) from dv.hub_client) clients,
               (select count(*) from dv.sat_client) client_versions,
               (select count(*) from dv.sat_store) store_versions,
               (select count(*) from dv.sat_product) product_versions,
               (select count(*) from dv.sat_card) card_versions
    """, [(50013, 53276, 21, 2260, 60002)])
    report.append("Все контрольные примеры совпали." if not errors else "\n".join(errors))
    output = ROOT / "reports" / "vault.md"
    output.parent.mkdir(exist_ok=True)
    output.write_text("\n".join(report) + "\n", encoding="utf-8")
    print(output.read_text())
    if errors:
        raise SystemExit(1)


if __name__ == "__main__":
    with session() as spark:
        verify(spark)
