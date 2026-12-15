"""Airflow 2.11 DAG for scheduled ingestion and import of a specific SEC quarter."""
import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="sec_quarterly_disclosures",
    description="Stage SEC files and apply a recoverable incremental Iceberg load",
    start_date=pendulum.datetime(2025, 1, 15, tz="UTC"),
    schedule="0 6 15 1,4,7,10 *",
    catchup=False,
    max_active_runs=1,
    params={"quarter": Param("", type="string", pattern=r"^(|20\d\dq[1-4])$")},
    default_args={"retries": 2, "retry_delay": timedelta(minutes=20)},
    user_defined_macros={
        "prior_quarter": lambda end: f"{end.subtract(months=1).year}q{(end.subtract(months=1).month - 1) // 3 + 1}"
    },
    tags=["sec", "iceberg"],
) as dag:
    stage = BashOperator(
        task_id="stage_sec_archive",
        cwd=os.environ.get("SEC_PORTFOLIO_DIR"),
        env={"SEC_QUARTER": "{{ params.quarter or prior_quarter(data_interval_end) }}"},
        append_env=True,
        bash_command=(
            'set -euo pipefail\n'
            '.venv/bin/python -m warehouse.source "$SEC_QUARTER" --user-agent "$SEC_USER_AGENT"'
        ),
        do_xcom_push=True,
    )
    load = BashOperator(
        task_id="load_iceberg",
        cwd=os.environ.get("SEC_PORTFOLIO_DIR"),
        env={"SEC_STAGED_PATH": "{{ ti.xcom_pull(task_ids='stage_sec_archive') }}"},
        append_env=True,
        bash_command=(
            'set -euo pipefail\n'
            'if [[ -n "${SEC_METASTORE_URI:-}" ]]; then\n'
            '  .venv/bin/python -m warehouse.lakehouse --metastore-uri "$SEC_METASTORE_URI" ingest "$SEC_STAGED_PATH"\n'
            'else\n'
            '  .venv/bin/python -m warehouse.lakehouse ingest "$SEC_STAGED_PATH"\n'
            'fi'
        ),
    )
    stage >> load
