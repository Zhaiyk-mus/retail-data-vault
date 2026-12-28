#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export SPARK_LOCAL_IP=127.0.0.1
export DBT_PROFILES_DIR="$PWD"
if [[ ! -d dbt_packages/dbt_utils ]]; then
    dbt deps
fi
python run.py --publish "$@"
