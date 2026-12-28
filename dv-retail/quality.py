"""Проверки поставок. Журнал не читает _defects.json."""
from collections import Counter, defaultdict
from datetime import timedelta
from statistics import median

from common import END

RULES = {
    'client_unique': 'warn', 'receipt_amount': 'warn', 'card_delay': 'warn',
    'positive_quantity': 'warn', 'zero_cost': 'error', 'receipt_exists': 'error',
}


def raw_checks(spark):
    # Группируем в Spark. На драйвер забираем только итоги по магазинам.
    rows = spark.sql("""
        select s.load_date, s.store_id, to_date(r.receipt_ts) as sold,
               count(r.receipt_id) as receipts,
               count_if(date_format(r.receipt_ts,'HH:mm') < s.opening_time or
                        date_format(r.receipt_ts,'HH:mm') >= s.closing_time) as outside
        from dv.raw_stores s left join dv.raw_receipts r
          on s.store_id = r.store_id and s.load_date = r.load_date
        where s.opening_time < s.closing_time
        group by s.load_date, s.store_id, to_date(r.receipt_ts)
    """).collect()
    volume, outside = Counter(), Counter()
    expected, present = defaultdict(set), defaultdict(set)
    deliveries = defaultdict(list)
    for row in rows:
        day = row.load_date
        volume[day] += row.receipts
        outside[day] += row.outside
        expected[day].add(row.store_id)
        if row.receipts:
            present[day].add(row.store_id)
            deliveries[row.sold, row.store_id].append(day)
    days = sorted(volume)
    if not days:
        raise ValueError("Нет данных для публикации")
    events = []
    for i, day in enumerate(days):
        n = volume[day]
        normal = median(volume[d] for d in days[i-7:i]) if i >= 7 else None
        deviation = 0 if normal is None or normal/2 <= n <= 2*normal else int(abs(n-normal))
        missing = expected[day] - present[day]
        events.extend([
            (day, day, 'receipt_volume', deviation),
            (day, day, 'opening_hours', outside[day] if outside[day] > 0.01*n else 0),
            (day, day, 'open_store', len(missing)),
        ])
        # У обычных опозданий окно два дня. До его закрытия отдельный
        # поздний чек ещё не подтверждает восстановление поставки магазина.
        if missing and all(deliveries[day, store] for store in missing):
            restored = max(day + timedelta(days=2),
                           max(min(deliveries[day, store]) for store in missing))
            if restored <= days[-1]:
                events.append((day, restored, 'open_store', 0))
    return days, events


def record_checks(spark, results):
    days, raw = raw_checks(spark)
    events = []
    def add(day, asof, name, layer, severity, count):
        status = ('fail' if severity == 'error' else 'warn') if count else 'pass'
        events.append((day, asof, name, layer, severity, status, int(count)))
    for day, asof, rule, n in raw:
        add(day, asof, rule, 'raw', 'error', n)

    tests = {item['unique_id'].split('.')[2]: item for item in results}
    if len(tests) != len(results) or not RULES.keys() <= tests.keys():
        raise RuntimeError('Не все тесты найдены в run_results.json')
    latest = {}
    for row in spark.table('dv.dq_staging').collect():
        day, asof, rule, n = row.load_date, row.evaluated_on, row.check_name, row.bad_rows
        if rule == 'card_delay' and n:
            asof = min(day + timedelta(days=3), END, days[-1])
        add(day, asof, rule, 'staging', RULES[rule], n)
        latest[day, rule] = max(latest.get((day, rule), (asof, n)), (asof, n))
    if set(latest) != {(d, rule) for d in days for rule in RULES}:
        raise RuntimeError('Неполная проверка staging')
    # dbt отдаёт общий итог теста. Раскладываем его по датам только при
    # точном совпадении статуса и количества с детализацией dq_staging.
    for name, severity in RULES.items():
        total = sum(latest[day, name][1] for day in days)
        expected = ('fail' if severity == 'error' else 'warn') if total else 'pass'
        item = tests[name]
        if item['status'] != expected or item['failures'] != total:
            raise RuntimeError(f"{name}: dbt {item['status']} {item['failures']}, ожидалось {expected} {total}")
    errors = []
    for name, item in tests.items():
        if name in RULES:
            continue
        if item['status'] != 'pass':
            errors.append(name)
        add(days[-1], days[-1], name, 'integrity', 'error',
            item['failures'] or int(item['status'] != 'pass'))

    spark.createDataFrame(events, """
        load_date date, evaluated_on date, check_name string, layer string,
        severity string, status string, bad_rows long
    """).createOrReplaceTempView('checks_in')
    spark.sql("""create table if not exists dv.dq_events using iceberg as
        select *, current_timestamp() checked_at from checks_in where false""")
    spark.sql("""insert into dv.dq_events
        select i.*, current_timestamp() from checks_in i left anti join dv.dq_events e
        on i.load_date=e.load_date and i.check_name=e.check_name and i.evaluated_on=e.evaluated_on""")
    if errors:
        raise RuntimeError(f"Нарушена целостность моделей: {errors}")
    for event in sorted(events):
        if event[5] != 'pass':
            print(*event, flush=True)
