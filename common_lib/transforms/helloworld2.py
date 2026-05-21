"""Second placeholder transform: pass-through with a different log tag."""
from __future__ import annotations

import logging
from typing import Any

from airflow.exceptions import AirflowException
from airflow.operators.python import get_current_context


logger = logging.getLogger(__name__)


def run(
    cfg: dict[str, Any],
    yaml_path: str,
    upstream_task_ids: dict[str, str],
) -> str:
    del yaml_path
    context = get_current_context()
    ti = context["ti"]
    upstream_key = "extract"
    if upstream_key not in upstream_task_ids:
        raise AirflowException(
            f"helloworld2 expects upstream {upstream_key!r}; got {upstream_task_ids}"
        )
    parquet_path = ti.xcom_pull(task_ids=upstream_task_ids[upstream_key])
    if not parquet_path:
        raise AirflowException(
            f"No parquet path from {upstream_task_ids[upstream_key]!r}"
        )
    logger.info(
        "helloworld2 transform (pass-through): %s note=%r",
        parquet_path,
        cfg.get("note"),
    )
    return parquet_path
