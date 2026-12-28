"""Загрузить исходные чистые файлы в отдельное хранилище день за днём."""
import argparse
import json
from datetime import timedelta
from fcntl import LOCK_EX, LOCK_NB, flock
from pathlib import Path
from shutil import copytree
from time import monotonic

from common import ROOT, START, session
from compare_runs import compare
from load_raw import load
from pipeline import publish
from verify_dq import require, verify


def check_publication(spark, n, elapsed):
    day = START + timedelta(days=n - 1)
    rows = spark.sql("""
        select sale_date, count(*) as positions
        from dv.mart_sales_line group by sale_date order by sale_date
    """).collect()
    dates = [START + timedelta(days=i) for i in range(n)]
    require([r.sale_date for r in rows] == dates, f'За {day} пропущены или добавлены даты')
    return {'as_of': str(day), 'days': {str(r.sale_date): r.positions for r in rows},
            'seconds': round(elapsed, 1)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('batch', type=Path, help='Чистый пакетный прогон с landing и warehouse')
    parser.add_argument('--resume', type=int, choices=range(1,15), help='Номер первой незавершённой даты')
    args = parser.parse_args()
    if ROOT == args.batch.resolve():
        parser.error('Для проверки задайте отдельный DV_ROOT')
    if not args.resume and (ROOT / 'warehouse').exists():
        parser.error('Выберите пустой каталог или --resume')
    ROOT.mkdir(parents=True, exist_ok=True)
    with (ROOT / '.run.lock').open('a') as lock:
        flock(lock, LOCK_EX | LOCK_NB)
        with session() as spark:
            spark.sparkContext.setLogLevel('ERROR')
            for n in range(args.resume or 1, 15):
                day = START + timedelta(days=n-1)
                folder = Path('landing') / str(day)
                meta = json.loads((args.batch/folder/'_ready.json').read_text())
                require(meta['defects'] == 'off' and meta['seed'] == 42, str(meta))
                copytree(args.batch/folder, ROOT/folder, dirs_exist_ok=True)
                start = monotonic()
                load(spark, day)
                publish(spark)
                row = check_publication(spark, n, monotonic() - start)
                with (ROOT/'daily.jsonl').open('a') as out:
                    print(json.dumps(row), file=out)
                print('PUBLISHED', row, flush=True)
            verify(spark)
            compare(spark, args.batch)


if __name__ == '__main__':
    main()
