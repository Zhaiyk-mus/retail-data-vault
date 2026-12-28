"""Приёмка 14 дней. Только здесь читаем контрольные ответы генератора."""
import csv
import json
from datetime import timedelta

from common import ROOT, START, session


def require(ok, message):
    if not ok:
        raise ValueError(message)


def verify(spark):
    days = [START + timedelta(days=i) for i in range(14)]
    reports = ROOT / 'reports'
    reports.mkdir(exist_ok=True)
    faults = {}
    for day in days:
        folder = ROOT / 'landing' / str(day)
        mode = json.loads((folder / '_ready.json').read_text())['defects']
        if mode == 'on':
            for issue in json.loads((folder / '_defects.json').read_text()):
                faults[day, issue['defect']] = issue['rows']
    require(len(faults) == (8 if mode == 'on' else 0), 'Неполный набор дефектов')
    events = spark.sql("""
        select load_date, evaluated_on, check_name, layer, severity, status, bad_rows, is_current
        from dv.dq_results order by load_date, check_name, evaluated_on
    """).collect()
    with (reports / 'dq_results.csv').open('w', encoding='utf-8-sig', newline='') as out:
        writer = csv.writer(out, lineterminator='\n')
        writer.writerow(events[0].asDict().keys())
        writer.writerows(events)
    issues = {(e.load_date, e.check_name): e.bad_rows for e in events if e.status != 'pass'}
    require(issues.keys() == faults.keys(), f'Факт {issues}, контроль {faults}')
    for key, n in issues.items():
        expected = {'open_store': 1, 'opening_hours': 1700}.get(key[1], faults[key])
        require(n == expected, f'{key}: получено {n}, ожидается {expected}')
    blocked = {e.load_date for e in events if e.is_current and e.status == 'fail'}
    require(blocked == ({days[7], days[9], days[10]} if faults else set()), str(blocked))
    for day in days:
        checks = [e for e in events if e.load_date == day and e.is_current and e.layer in ('raw','staging')]
        require(len(checks) == 9, f'{day}: неполный журнал')
    if faults:
        for i, fixed, rule in [(5,6,'zero_cost'), (7,9,'open_store')]:
            observed = [(e.evaluated_on.day,e.status) for e in events
                        if e.load_date.day == i and e.check_name == rule]
            require(observed == [(i,'fail'),(fixed,'pass')], str(observed))
        history = spark.sql("""select count(*) total, count_if(f.cost > 0) fixed
            from dv.sat_receipt_line z left join dv.sat_receipt_line f
            on z.receipt_line_hk=f.receipt_line_hk and f.load_date=date '2027-01-06'
            where z.load_date=date '2027-01-05' and z.cost=0""").first()
        require(history.total == history.fixed == faults[days[4], 'zero_cost'],
                f'Потеря версий себестоимости {history}')
        orphans = spark.sql("""select count(*) from dv.link_receipt_line l
              left anti join dv.sat_receipt s using (receipt_hk)""").first()[0]
        require(orphans == 50, 'Не все позиции без шапок сохранились в Vault')
    sales = spark.sql("""
        select sale_date, count(distinct receipt_id) receipts, count(*) positions,
               count_if(cost <= 0) zeros, count(distinct store_id) stores
        from dv.mart_sales_line group by sale_date order by sale_date
    """).collect()
    require({s.sale_date for s in sales} == set(days) - blocked, str(sales))
    require(all(s.zeros == 0 and s.stores == 20 for s in sales), str(sales))
    demo = spark.sql("""select count(*), sum(amount_with_vat), min(cost), max(cost),
                 min(card_id), min(client_id), min(client_phone)
           from dv.mart_sales_line where receipt_id = '20270102-001'""").first()
    require(tuple(demo) == (3,1500,305,305,60001,20001,'TEL-020001-1'), str(demo))
    lines = ['# Проверка качества за 1–14 января 2027', '',
             f'Режим `--defects {mode}`. Обнаружено {len(issues)} из {len(faults)} дефектов. '
             f'Опубликовано {len(sales)} дней, {sum(r.receipts for r in sales)} чеков, '
             f'{sum(r.positions for r in sales)} товарных позиций.', '',
             'День | Правило | Нарушения | Статус | Дата проверки по данным',
             '---|---|---:|---|---']
    lines += [f'{e.load_date} | {e.check_name} | {e.bad_rows} | {e.status} | {e.evaluated_on}'
              for e in events if (e.load_date,e.check_name) in issues]
    lines += ['', 'День продажи | Чеков | Позиций | Магазинов', '---|---:|---:|---:']
    lines += [f'{s.sale_date} | {s.receipts} | {s.positions} | {s.stores}' for s in sales]
    lines += ['', 'Проверен чек 20270102-001. Карта 60001, клиент 20001, телефон TEL-020001-1, '
              'три позиции на 1 500 ₸, себестоимость каждой после переоценки 305 ₸.']
    if faults:
        lines += ['', '7 января отсутствовал пакет из 300 чеков одного магазина. '
                  '8 января сдвинуто 1 800 чеков, из них 1 700 за пределами рабочего времени. '
                  '11 января недостаёт 4 500 чеков к медиане. Предупреждение по картам за 13 января '
                  'предварительное, учебная история закрыта 14 января.']
    (reports / 'quality.md').write_text('\n'.join(lines) + '\n')
    print(lines[2])


if __name__ == '__main__':
    with session() as spark:
        verify(spark)
