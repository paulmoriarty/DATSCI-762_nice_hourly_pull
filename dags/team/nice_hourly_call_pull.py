"""Run the NiCE CXone call pull for the prior completed UTC hour."""

import pendulum

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG


with DAG(
    dag_id="nice_hourly_call_pull",
    start_date=pendulum.datetime(2026, 12, 3, tz="UTC"),
    schedule="30 * * * *",
    catchup=False,
    max_active_runs=4,
    tags=["team", "nice"],
) as dag:
    BashOperator(
        task_id="pull_calls",
        bash_command=(
            'if [[ -z "${NICE_ACCESS_KEY_ID:-}" '
            '|| -z "${NICE_ACCESS_KEY_SECRET:-}" ]]; then\n'
            '  echo "NiCE Connection needs a login and password" >&2\n'
            '  exit 1\n'
            'fi\n'
            "exec /home/airflow/miniforge3/envs/airflow-3.1.6/bin/python "
            "/work/airflow/jobs/prod/DATSCI-762_nice_hourly_pull/"
            "nice_hourly_call_pull.py"
        ),
        env={
            "NICE_ACCESS_KEY_ID": "{{ conn.nice_cxone.login }}",
            "NICE_ACCESS_KEY_SECRET": "{{ conn.nice_cxone.password }}",
            "END_TIME_UTC": (
                "{{ (data_interval_end - macros.timedelta(minutes=30))"
                ".in_timezone('UTC').strftime('%Y-%m-%dT%H:%M:%S%z') }}"
            ),
        },
        append_env=True,
        do_xcom_push=False,
    )
