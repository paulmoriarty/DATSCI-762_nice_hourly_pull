"""Run the NiCE CXone call pull for the prior completed UTC hour."""

from datetime import timedelta

import pendulum

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG


with DAG(
    dag_id="nice_hourly_call_pull",
    start_date=pendulum.datetime(2026, 12, 3, tz="UTC"),
    schedule="30 * * * *",
    catchup=True,
    max_active_runs=4,
    tags=["team", "nice"],
) as dag:
    BashOperator(
        task_id="pull_calls",
        retries=3,
        retry_delay=timedelta(minutes=10),
        retry_exponential_backoff=True,
        bash_command=(
            "source /home/airflow/.bashrc\n"
            'if [[ -z "${NICE_ACCESS_KEY_ID:-}" '
            '|| -z "${NICE_ACCESS_KEY_SECRET:-}" ]]; then\n'
            '  echo "NiCE keys are missing from /home/airflow/.bashrc" >&2\n'
            '  exit 1\n'
            'fi\n'
            "exec /home/airflow/miniforge3/envs/airflow-3.1.6/bin/python "
            "/work/airflow/jobs/prod/DATSCI-762_nice_hourly_pull/"
            "nice_hourly_call_pull.py"
        ),
        env={
            "END_TIME_UTC": (
                "{{ (data_interval_end - macros.timedelta(minutes=30))"
                ".in_timezone('UTC').strftime('%Y-%m-%dT%H:%M:%S%z') }}"
            ),
        },
        append_env=True,
        do_xcom_push=False,
    )
