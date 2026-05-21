"""Build a TaskGroup for one table from conventional config paths."""
from __future__ import annotations

import logging
from pathlib import Path

from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from common_lib.config.table_config import load_table_config
from common_lib.tasks.stage_tasks import run_extract, run_transform, run_upload


logger = logging.getLogger(__name__)


def build_table_taskgroup(dag_dir: Path | str, table_name: str) -> TaskGroup:
    """
    Build a TaskGroup named ``table_name`` under ``dag_dir``.

    Config layout (by convention):

    * ``config/extract/<table>.yaml`` — optional ``include_transform: true|false``
    * ``config/upload/<table>.yaml``
    * ``config/transform/<table>.yaml`` — when ``include_transform`` is true

    Wiring:

    * ``include_transform: false`` (default) → ``extract >> upload``
    * ``include_transform: true`` → ``extract >> transform >> upload``
    """
    cfg = load_table_config(dag_dir, table_name)

    logger.info(
        "Building TaskGroup %r in DAG %r (transform=%s)",
        cfg.table_name,
        cfg.dag_dir.name,
        cfg.include_transform,
    )

    with TaskGroup(group_id=cfg.table_name) as group:
        extract_op = PythonOperator(
            task_id="extract",
            python_callable=run_extract,
            op_kwargs={
                "yaml_path": str(cfg.extract_path),
                "upstream_task_ids": {},
            },
        )

        if cfg.include_transform:
            transform_op = PythonOperator(
                task_id="transform",
                python_callable=run_transform,
                op_kwargs={
                    "yaml_path": str(cfg.transform_path),
                    "upstream_task_ids": {"extract": extract_op.task_id},
                },
            )
            extract_op >> transform_op
            upload_op = PythonOperator(
                task_id="upload",
                python_callable=run_upload,
                op_kwargs={
                    "yaml_path": str(cfg.upload_path),
                    "parquet_upstream": "transform",
                    "upstream_task_ids": {
                        "transform": transform_op.task_id,
                    },
                },
            )
            transform_op >> upload_op
            logger.info(
                "Wired %s: extract >> transform >> upload",
                cfg.table_name,
            )
        else:
            upload_op = PythonOperator(
                task_id="upload",
                python_callable=run_upload,
                op_kwargs={
                    "yaml_path": str(cfg.upload_path),
                    "parquet_upstream": "extract",
                    "upstream_task_ids": {"extract": extract_op.task_id},
                },
            )
            extract_op >> upload_op
            logger.info("Wired %s: extract >> upload", cfg.table_name)

        del upload_op

    return group
