"""Run the NiCE CXone call pull for the prior completed UTC hour."""

import shlex
from datetime import timedelta

import pendulum

from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.sdk import DAG

SSH_CONN_ID = "ssh_co01svp-tpas01"
REMOTE_JOB_ROOT = "/work/airflow/jobs/prod/usrhdd/co01svp-tpas01/nice"
REMOTE_PYTHON = "/home/airflow/miniforge3/envs/py312/bin/python"
PROGRAM = "nice_hourly_call_pull.py"

WINDOW_END_UTC = (
    "{{ (data_interval_end - macros.timedelta(minutes=30))"
    '.in_timezone("UTC").strftime("%Y-%m-%dT%H:%M:%S%z") }}'
)


def build_command() -> str:
    """Build the remote command with the scheduled UTC extraction window."""
    command = (
        "source /home/airflow/.bashrc; "
        "umask 0002; "
        "set -euo pipefail; "
        'if [[ -z "${NICE_ACCESS_KEY_ID:-}" '
        '|| -z "${NICE_ACCESS_KEY_SECRET:-}" ]]; then '
        'echo "NiCE keys are missing from /home/airflow/.bashrc" >&2; '
        "exit 1; fi; "
        f"cd {shlex.quote(REMOTE_JOB_ROOT)}; "
        f"export END_TIME_UTC={shlex.quote(WINDOW_END_UTC)}; "
        f"exec {shlex.quote(REMOTE_PYTHON)} {shlex.quote(PROGRAM)}"
    )
    return f"/bin/bash -lc {shlex.quote(command)}"


with DAG(
    dag_id="nice_hourly_call_pull",
    start_date=pendulum.datetime(2026, 12, 3, tz="UTC"),
    schedule="30 * * * *",
    catchup=True,
    max_active_runs=4,
    tags=["team", "nice"],
) as dag:
    SSHOperator(
        task_id="pull_calls",
        ssh_conn_id=SSH_CONN_ID,
        retries=3,
        retry_delay=timedelta(minutes=10),
        retry_exponential_backoff=True,
        command=build_command(),
        cmd_timeout=None,
        get_pty=True,
        do_xcom_push=False,
    )
