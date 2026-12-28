"""Независимая сверка файлов с дефектами и без них на одном seed."""
import argparse
from collections import Counter
from datetime import timedelta
import json
from pathlib import Path

import pyarrow.parquet as pq

from common import ROOT
from verify_dq import require


def verify(clean, faulty):
    def data(day, source, root=faulty):
        path = root / 'landing' / f'2027-01-{day:02}'
        return pq.read_table(path / f'src_{source}' / 'data.parquet').to_pylist()

    def checks(day, root=faulty):
        return {r['receipt_id']: r for r in data(day, 'receipts', root)}

    def positions(day, root=faulty):
        return {(r['receipt_id'], r['line_no']): r for r in data(day, 'receipt_lines', root)}

    cases = []
    def confirm(condition, note):
        require(condition, note)
        cases.append('- ' + note)

    for root, model in ((clean,'off'), (faulty,'on')):
        meta = json.loads((root / 'landing/2027-01-01/_ready.json').read_text())
        require(meta['defects'] == model, f'Ожидался режим {model}')
        if model == 'off':
            seed = meta['seed']
        else:
            require(meta['seed'] == seed, 'Выберите одинаковый seed')

    persons = data(3, 'clients')
    pairs = {(p['client_id'], p['phone']) for p in persons}
    confirm(len(pairs) == 50200 and len({k for k, _ in pairs}) == 50000,
            '3 января встречаются 50 200 пар клиента и телефона при 50 000 клиентах.')
    zeros, originals, incoming = positions(5), positions(5, clean), positions(6)
    confirm(zeros.keys() == originals.keys() and all(
        row['cost'] == 0 and incoming[k] == originals[k] for k, row in zeros.items()),
        f'5 января обнулены {len(zeros)} позиций. 6 января каждая совпала с исходной по всем полям.')
    expected = checks(7, clean)
    absent = expected.keys() - checks(7).keys()
    arrived = checks(9)
    confirm(len(absent) == 300 and all(expected[k]['store_id'] == 7 and
            expected[k] == arrived[k] for k in absent),
            'Все 300 пропавших шапок магазина № 7 от 7 января доставлены без изменений 9 января.')
    source = checks(8, clean)
    deltas = Counter(source[k]['receipt_ts'] - r['receipt_ts'] for k, r in checks(8).items())
    confirm(deltas == {timedelta():4200, timedelta(hours=5):1800},
            '8 января сдвинуто ровно 1 800 из 6 000 отметок времени на пять часов назад.')
    headers = {k for day in range(1,15) for k in checks(day)}
    confirm(sum(k not in headers for k,_ in positions(10)) == 50,
            'Для 50 позиций 10 января шапки отсутствуют во всех 14 поставках.')
    counts = Counter(r['store_id'] for r in checks(11).values())
    confirm(len(counts) == 20 and set(counts.values()) == {75},
            '11 января все 20 магазинов передали по 75 чеков.')
    totals = Counter()
    for (k,_), row in positions(12).items():
        totals[k] += row['amount_with_vat']
    confirm(sum(abs(r['total_amount'] - totals[k]) > 1 for k,r in checks(12).items()) == 100,
            '12 января в 100 чеках сумма позиций расходится с шапкой более чем на 1 ₸.')
    cards = set()
    for day in range(1,15):
        file = faulty / 'landing' / f'2027-01-{day:02}' / 'src_cards/data.parquet'
        cards.update(pq.read_table(file, columns=['card_id']).column(0).to_pylist())
    confirm(sum(r['card_id'] is not None and r['card_id'] not in cards
                for r in checks(13).values()) == 30,
            '30 чеков 13 января содержат карты, отсутствующие во всех доступных справочниках.')
    report = '# Независимая сверка исходных файлов\n\n' + '\n'.join(cases) + '\n'
    print(report)
    (clean / 'reports').mkdir(exist_ok=True)
    (clean / 'reports/deliveries.md').write_text(report)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('faulty', type=Path)
    verify(ROOT, parser.parse_args().faulty)
