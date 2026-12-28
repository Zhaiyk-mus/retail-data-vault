"""Сначала строим историю, затем читаем тесты и публикуем разрешённые дни."""
import json
import os
import shutil
from pathlib import Path

from dbt.cli.main import dbtRunner

from common import ROOT, session

PROJECT = Path(__file__).resolve().parent


def dbt(*args, tests=False):
    target = ROOT / 'target'
    os.environ['DBT_PROFILES_DIR'] = str(PROJECT)
    os.environ['DBT_TARGET_PATH'] = str(target)
    os.environ['DV_ROOT'] = str(ROOT)
    os.environ['DBT_LOG_PATH'] = str(ROOT / 'logs')
    from pyspark.sql import SparkSession
    active = SparkSession.getActiveSession()
    if active is not None:
        active.sql('create namespace if not exists dv')
    result = dbtRunner().invoke(list(args))
    if result.exception:
        raise result.exception
    if not tests and not result.success:
        raise RuntimeError(f"Ошибка dbt {args}")
    if tests:
        path = target / 'run_results.json'
        data = json.loads(path.read_text())
        if data['metadata']['invocation_id'] != result.result.args.get('invocation_id', data['metadata']['invocation_id']):
            raise RuntimeError('Устаревший артефакт dbt')
        shutil.copyfile(path, target / 'quality_results.json')
        return data['results']


def build_vault(spark, day):
    os.environ['DV_AS_OF'] = day.isoformat()
    dbt('run', '--exclude', 'dq_results', 'mart_sales_line')
    results = dbt('test', '--exclude', 'dq_results', 'mart_sales_line', tests=True)
    from quality import record_checks
    record_checks(spark, results)
    dbt('source', 'freshness', '--select', 'source:raw')


def publish_sales(spark, day):
    from sales_changes import capture
    os.environ['DV_AS_OF'] = day.isoformat()
    dbt('build', '--select', 'dq_results', 'mart_sales_line')
    capture(spark, day)


def publish(spark, expected_day=None):
    day = expected_day or spark.sql("select max(load_date) from dv.raw_stores").first()[0]
    build_vault(spark, day)
    publish_sales(spark, day)


if __name__ == '__main__':
    with session() as spark:
        publish(spark)
