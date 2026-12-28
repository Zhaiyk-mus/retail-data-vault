"""Airflow 2.11. Логическая дата соответствует дню учебной поставки."""
import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

project = Path(os.environ.get('RETAIL_PROJECT', Path(__file__).resolve().parents[1]))
python = os.environ.get('RETAIL_PYTHON', str(project / '.venv/bin/python'))
mode = os.environ.get('RETAIL_DEFECTS','off')
data_dir = os.environ.get('RETAIL_DATA', str(project / ('airflow_data_' + mode)))

with DAG(
    'dv_retail',
    start_date=pendulum.datetime(2027,1,1,tz='UTC'),
    end_date=pendulum.datetime(2027,1,14,tz='UTC'),
    schedule='@daily', catchup=True, max_active_runs=1,
    default_args={'retries':2, 'retry_delay':timedelta(minutes=2),
                  'depends_on_past':True},
    tags=['retail','iceberg'],
) as dag:
    def stage(name):
        return BashOperator(
            task_id=name, cwd=str(project), append_env=True,
            env={'DV_ROOT':data_dir,'RETAIL_PYTHON':python, 'PYSPARK_PYTHON':python,
                 'RETAIL_DATE':'{{ ds }}','RETAIL_DEFECTS':mode,
                 'SPARK_LOCAL_IP':'127.0.0.1','DBT_PROFILES_DIR':str(project)},
            bash_command='exec "$RETAIL_PYTHON" airflow_step.py '+name+' "$RETAIL_DATE" --defects "$RETAIL_DEFECTS"',
        )

    stage('generate') >> stage('raw') >> stage('checks') >> stage('vault') >> stage('publish')
