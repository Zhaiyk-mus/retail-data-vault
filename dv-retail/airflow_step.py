"""Одна задача DAG в окружении проекта, без зависимостей Airflow."""
import argparse
from datetime import timedelta
from fcntl import LOCK_EX, LOCK_NB, flock
from common import ROOT, START, parse_day, session


def execute(spark, task, day, mode):
    if task == 'generate':
        from generate import generate
        if day > START and not (ROOT / f'.published-{day-timedelta(days=1)}').exists():
            raise RuntimeError('Сначала завершите предыдущую дату в этом каталоге Airflow')
        generate(spark, day, 42, mode)
        return
    if task == 'raw':
        from load_raw import load
        load(spark, day)
        return
    latest = spark.sql('select max(load_date) from dv.raw_stores').first()[0]
    if latest < day:
        raise RuntimeError(f'Не загружен Raw за {day}')
    if task == 'checks':
        from quality import raw_checks
        days, events = raw_checks(spark)
        if day not in days:
            raise RuntimeError(f'Отсутствуют данные за {day}')
        for source, evaluated, name, count in events:
            if evaluated == day:
                print(f'Raw {source} {name}: {count}', flush=True)
        return
    from pipeline import build_vault, publish_sales
    if task == 'vault':
        build_vault(spark, latest)
        return
    publish_sales(spark, latest)
    blocked = spark.sql("""select load_date, check_name, bad_rows from dv.dq_results
        where is_current and status='fail' and severity='error' order by load_date""").collect()
    for row in blocked:
        print(f'БЛОКИРОВКА {row.load_date} — {row.check_name}, нарушений: {row.bad_rows}. '
              'Vault загружен. Дата исключена из публикации.', flush=True)
    if not blocked:
        print('Активных блокировок нет', flush=True)
    (ROOT / f'.published-{day}').touch()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('task', choices=['generate','raw','checks','vault','publish'])
    parser.add_argument('day', type=parse_day)
    parser.add_argument('--defects', choices=['off','on'], default='off')
    args = parser.parse_args()
    ROOT.mkdir(parents=True,exist_ok=True)
    with (ROOT/'.run.lock').open('a') as lock:
        flock(lock, LOCK_EX | LOCK_NB)
        with session() as spark:
            execute(spark,args.task,args.day,args.defects)
