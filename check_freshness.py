"""Запуск dbt source freshness в общей сессии Spark с календарём задания."""
import argparse
import os
from datetime import date
from common import session
from pipeline import dbt

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--date', required=True, type=date.fromisoformat)
    args = parser.parse_args()
    os.environ['DV_AS_OF'] = args.date.isoformat()
    with session():
        dbt('source', 'freshness', '--select', 'source:raw')
