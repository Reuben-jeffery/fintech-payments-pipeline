"""Run the payments pipeline every day: generate, clean, load to Iceberg."""
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT = Path(__file__).resolve().parents[1]
RUN = f"cd {PROJECT} && .venv/bin/python"
# Each run handles the day before, because that day is complete
DAY = "{{ macros.ds_add(dag_run.run_after.astimezone(dag.timezone) | ds, -1) }}"

with DAG(
    dag_id="payments_pipeline",
    schedule="0 6 * * *",  # every day at 6am Lagos time
    start_date=pendulum.datetime(2026, 12, 28, tz="Africa/Lagos"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["fintech"],
) as dag:
    generate = BashOperator(task_id="generate_payments", bash_command=f"{RUN} generate_payments.py {DAY}")
    clean = BashOperator(task_id="clean_payments", bash_command=f"{RUN} clean_payments.py {DAY}")    
    # No retries here: bad data stays bad, so stop straight away
    check = BashOperator(task_id="check_quality", bash_command=f"{RUN} check_quality.py {DAY}", retries=0)
    load = BashOperator(task_id="load_iceberg", bash_command=f"{RUN} load_iceberg.py {DAY}")


    warehouse = BashOperator(task_id="load_snowflake", bash_command=f"{RUN} load_snowflake.py {DAY}")

    generate >> clean >> check >> load >> warehouse