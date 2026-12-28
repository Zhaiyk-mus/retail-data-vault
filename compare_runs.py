"""Сравнить два независимых 14-дневных хранилища Iceberg по содержимому."""
import argparse
from pathlib import Path

from common import ROOT, session


def compare(spark, other):
    if ROOT.resolve() == other.resolve():
        raise ValueError("Нужны два разных каталога")
    def read(root, name):
        location = root.resolve() / 'warehouse' / 'dv' / name
        return spark.read.format('iceberg').load(str(location))
    for root in (ROOT, other):
        if read(root, "raw_stores").select('load_date').distinct().count() != 14:
            raise ValueError(f'Ожидалось 14 дней в {root}')
    results = ['# Сравнение двух хранилищ через exceptAll', '',
               'Модель | Только первое | Только второе', '---|---:|---:']
    differences = 0
    tables = sorted(p.stem for p in Path(__file__).with_name('models').joinpath('vault').glob('*.sql'))
    for name in tables + ['pit_card', 'pit_client', 'mart_sales_line']:
        a = read(ROOT, name)
        b = read(other, name)
        if set(a.dtypes) != set(b.dtypes):
            raise ValueError(f'{name}: схемы отличаются')
        b = b.select(*a.columns)
        left = a.exceptAll(b).count()
        right = b.exceptAll(a).count()
        differences += left + right
        results.append(f'{name} | {left} | {right}')
        print(results[-1], flush=True)
    (ROOT / 'reports').mkdir(exist_ok=True)
    (ROOT / 'reports' / 'comparison.md').write_text('\n'.join(results) + '\n')
    if differences:
        raise ValueError(f'Расхождений: {differences}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('other', type=Path)
    with session() as spark:
        compare(spark, parser.parse_args().other)
