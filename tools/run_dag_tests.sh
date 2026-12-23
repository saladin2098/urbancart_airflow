#!/usr/bin/env bash
# Runs tests/test_dag.py inside the Airflow container, one process per test. Every test gets its own
# throwaway warehouse and Airflow metadata database, so real runs and tables are never touched.
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose exec -T airflow sh -c 'rm -rf /tmp/dagtests && mkdir -p /tmp/dagtests/project && cd /tmp/dagtests/project &&
  ln -s /opt/airflow/dags dags && ln -s /opt/airflow/data data &&
  pip install -q --disable-pip-version-check --target /tmp/dagtests/lib pytest==8.3.4'
docker compose cp tests airflow:/tmp/dagtests/project/tests >/dev/null 2>&1

run_one() {
  local name=$1 db="urbancart_$1"
  docker compose exec -T postgres psql -qU airflow -c "DROP DATABASE IF EXISTS $db WITH (FORCE)" -c "CREATE DATABASE $db OWNER urbancart"
  docker compose exec -T \
    -e AIRFLOW_HOME="/tmp/dagtests/$name" \
    -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:////tmp/dagtests/$name.db" \
    -e AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/dags \
    -e PYTHONPATH=/opt/airflow/include:/tmp/dagtests/lib \
    -e URBANCART_TEST_DSN="postgresql://urbancart:urbancart@postgres:5432/$db" \
    airflow sh -c "cd /tmp/dagtests/project && airflow db migrate >/tmp/dagtests/$name.log 2>&1 &&
                   timeout 150 python -m pytest -q -p no:cacheprovider --tb=short tests/test_dag.py::$name"
  docker compose exec -T postgres psql -qU airflow -c "DROP DATABASE $db"
}

pids=()
for name in $(grep -oP '^def \Ktest_\w+' tests/test_dag.py); do
  run_one "$name" & pids+=($!)
done
status=0
for pid in "${pids[@]}"; do wait "$pid" || status=1; done
exit $status
