"""DAG shell: one TaskGroup per table under config/extract/."""
from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG

from common_lib.config.table_config import discover_table_names
from common_lib.tasks.build_table_taskgroup import build_table_taskgroup

HERE = Path(__file__).resolve().parent

default_args = {
    "owner": "allen",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

with DAG(
    dag_id=HERE.name,
    description=f"ETL for {HERE.name} -> Azure Blob",
    start_date=datetime(2026, 1, 1),
    schedule='@monthly',
    catchup=False,
    default_args=default_args,
    tags=[HERE.name, "azure_blob", "etl"],
    max_active_runs=1,
):
    for table_name in discover_table_names(HERE):
        build_table_taskgroup(HERE, table_name)
