#!/usr/bin/env bash
# Два окружения: Airflow управляет расписанием, Spark и dbt работают в .venv.
set -euo pipefail
cd "$(dirname "$0")"
export RETAIL_PROJECT="$PWD"
export RETAIL_PYTHON="${RETAIL_PYTHON:-$PWD/.venv/bin/python}"
export RETAIL_DEFECTS="${RETAIL_DEFECTS:-off}"
export RETAIL_DATA="${RETAIL_DATA:-$PWD/airflow_data_$RETAIL_DEFECTS}"
export AIRFLOW_HOME="${AIRFLOW_HOME:-$PWD/.airflow-$RETAIL_DEFECTS}"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__WEBSERVER__WEB_SERVER_HOST=127.0.0.1
export DBT_PROFILES_DIR="$PWD"
export SPARK_LOCAL_IP=127.0.0.1
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-11-openjdk-$(dpkg --print-architecture)}"
af="${RETAIL_AIRFLOW:-$PWD/.venv-airflow/bin/airflow}"
if [[ ! -x "$af" || ! -x "$RETAIL_PYTHON" ]]; then
    echo 'Установите оба окружения по reports/stage7.md' >&2
    exit 1
fi
export PATH="$(dirname "$af"):$PATH"
if [[ ! -d dbt_packages/dbt_utils ]]; then
    "$(dirname "$RETAIL_PYTHON")/dbt" deps
fi
if [[ $# == 0 ]]; then
    set -- standalone
fi
exec "$af" "$@"
