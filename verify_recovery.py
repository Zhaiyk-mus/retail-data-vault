"""Опубликовать историю по датам, проверяя фактические строки после каждой записи."""
import argparse
import json
from datetime import timedelta
from fcntl import LOCK_EX, LOCK_NB, flock
from pathlib import Path
from shutil import copytree

from common import ROOT, START, session
from load_raw import load
from pipeline import publish
from verify_dq import require


def inspect(spark, n):
    rows = spark.sql("""
        select day(sale_date) as d, count(*) as positions,
               count_if(cost <= 0 or cost is null) as invalid_cost,
               count_if(receipt_load_date = date '2027-01-05' and is_late) as late5,
               max(if(receipt_id='20270105-001' and line_no=1,cost,null)) as demo,
               count(distinct if(store_id=7,receipt_id,null)) as store7
        from dv.mart_sales_line group by sale_date order by sale_date
    """).collect()
    active = spark.sql("""
        select day(load_date) d, check_name, status, bad_rows from dv.dq_results
        where is_current and severity='error' and status <> 'pass'
    """).collect()
    expected = {5: {5:'zero_cost'}, 6: {}, 7:{7:'open_store'},
                8:{7:'open_store',8:'opening_hours'}, 9:{8:'opening_hours'}}[n]
    require({r.d:r.check_name for r in active} == expected, f'{n}: {active}')
    actual = {r.d:r.positions for r in rows}
    require(set(actual) == set(range(1,n+1))-expected.keys(), f'{n}: {actual}')
    require(sum(r.invalid_cost for r in rows) == 0, f'{n}: нулевая себестоимость в витрине')
    late = sum(r.late5 for r in rows)
    require(late == (0 if n == 5 else 718), f'{n}: поздних строк от 5 января {late}')
    cost = next((int(r.demo) for r in rows if r.demo is not None),None)
    require(cost == {5:None,6:300,7:305,8:305,9:305}[n], f'{n}: себестоимость {cost}')
    restored = next((r.store7 for r in rows if r.d == 7),0)
    require(restored == (300 if n == 9 else 0), f'{n}: магазин 7, чеков {restored}')
    return {'as_of':n, 'positions_by_date':actual, 'blocked':expected,
            'late_lines_from_5':late, 'demo_cost':cost, 'store7_on_7':restored,
            'invalid_cost':sum(r.invalid_cost for r in rows)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('source',type=Path, help='Каталог с landing, режим on и seed 42')
    parser.add_argument('--resume',type=int,choices=range(5,10))
    args = parser.parse_args()
    if ROOT == args.source.resolve():
        parser.error('Задайте новый DV_ROOT отдельно от исходных данных')
    if not args.resume and (ROOT / 'warehouse').exists():
        parser.error('Нужен отдельный пустой каталог или --resume')
    ROOT.mkdir(parents=True,exist_ok=True)
    out = ROOT / 'reports'
    out.mkdir(exist_ok=True)
    with (ROOT/'.run.lock').open('a') as lock:
        flock(lock, LOCK_EX | LOCK_NB)
        with session() as spark:
            spark.sparkContext.setLogLevel("ERROR")
            for n in range(args.resume or 1, 10):
                day = START + timedelta(days=n-1)
                folder = Path('landing') / str(day)
                meta = json.loads((args.source/folder/'_ready.json').read_text())
                require(meta['defects']=='on' and meta['seed']==42, str(meta))
                copytree(args.source/folder, ROOT/folder, dirs_exist_ok=True)
                load(spark,day)
                if n < 5:
                    continue
                publish(spark)
                result = inspect(spark,n)
                (out/f'day_{n}.json').write_text(json.dumps(result,indent=2)+'\n')
                print('RECOVERY',result,flush=True)


if __name__=='__main__':
    main()
