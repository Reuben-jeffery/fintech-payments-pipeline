#!/bin/bash
cd "$(dirname "$0")"
export AIRFLOW_HOME=~/airflow-payments
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__API__PORT=8081
export AIRFLOW__API__BASE_URL=http://localhost:8081
export PATH=~/airflow-venv/bin:$PATH
airflow standalone