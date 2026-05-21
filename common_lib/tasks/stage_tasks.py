"""Airflow callables for extract, transform, and upload stages."""
from __future__ import annotations

import logging
from typing import Any

from airflow.exceptions import AirflowException
from airflow.operators.python import get_current_context

from common_lib.config.load_yaml import load_yaml_mapping
from common_lib.connector_class import EXPORT_CONNECTORS, IMPORT_CONNECTORS
from common_lib.transforms import TRANSFORM_HANDLERS


logger = logging.getLogger(__name__)


def run_extract(yaml_path: str, upstream_task_ids: dict[str, str]) -> str:
    del upstream_task_ids
    cfg = load_yaml_mapping(yaml_path)
    context = get_current_context()
    engine = str(cfg.get("engine") or "").strip().lower()

    connector_cls = IMPORT_CONNECTORS.get(engine)
    if connector_cls is None:
        raise AirflowException(
            f"Unsupported engine {engine!r} in {yaml_path}; "
            f"known engines: {sorted(IMPORT_CONNECTORS)}"
        )

    schema = str(cfg.get("schema") or "").strip()
    if not schema:
        raise AirflowException(f"extract YAML {yaml_path} requires 'schema'")

    logger.info(
        "Building %s for %s (predicate=%r)",
        connector_cls.__name__,
        cfg["table"],
        cfg.get("predicate"),
    )
    importer = connector_cls(
        connection_id_import=cfg["connection_id_import"],
        database=cfg["database"],
        schema=schema,
        table=cfg["table"],
        predicate=cfg.get("predicate"),
    )
    return importer.to_parquet(**context)


def run_transform(yaml_path: str, upstream_task_ids: dict[str, str]) -> str:
    cfg = load_yaml_mapping(yaml_path)
    handler = str(cfg.get("handler") or "").strip().lower()
    if not handler:
        raise AirflowException(
            f"transform YAML {yaml_path} requires 'handler' "
            f"(known: {sorted(TRANSFORM_HANDLERS)})"
        )
    transform_fn = TRANSFORM_HANDLERS.get(handler)
    if transform_fn is None:
        raise AirflowException(
            f"Unknown transform handler {handler!r} in {yaml_path}; "
            f"known handlers: {sorted(TRANSFORM_HANDLERS)}"
        )
    return transform_fn(cfg, yaml_path, upstream_task_ids)


def _resolve_export_class(cfg: dict[str, Any], yaml_path: str) -> type:
    explicit = str(cfg.get("export_engine") or "").strip().lower()
    if explicit:
        cls = EXPORT_CONNECTORS.get(explicit)
        if cls is None:
            raise AirflowException(
                f"Unknown export_engine {explicit!r} in {yaml_path}; "
                f"known: {sorted(EXPORT_CONNECTORS)}"
            )
        return cls
    if len(EXPORT_CONNECTORS) == 1:
        for export_cls in EXPORT_CONNECTORS.values():
            return export_cls
    if not EXPORT_CONNECTORS:
        raise AirflowException("No export connectors registered; cannot upload.")
    raise AirflowException(
        f"Multiple export connectors registered ({sorted(EXPORT_CONNECTORS)}); "
        f"add `export_engine:` to {yaml_path}."
    )


def run_upload(
    yaml_path: str,
    parquet_upstream: str,
    upstream_task_ids: dict[str, str],
) -> str:
    cfg = load_yaml_mapping(yaml_path)
    context = get_current_context()
    ti = context["ti"]
    if parquet_upstream not in upstream_task_ids:
        raise AirflowException(
            f"upload expected parquet_upstream {parquet_upstream!r} in "
            f"{upstream_task_ids}"
        )
    parquet_path = ti.xcom_pull(task_ids=upstream_task_ids[parquet_upstream])
    if not parquet_path:
        raise AirflowException(
            f"No parquet path returned by {upstream_task_ids[parquet_upstream]!r}"
        )

    dag = context.get("dag")
    container_name = str(getattr(dag, "dag_id", None) or "manual").replace(
        "_", "-"
    )

    schema = str(cfg.get("schema") or "").strip()
    if not schema:
        raise AirflowException(f"upload YAML {yaml_path} requires 'schema'")

    export_cls = _resolve_export_class(cfg, yaml_path)
    logger.info(
        "Building %s for %s -> container=%r",
        export_cls.__name__,
        cfg["table"],
        container_name,
    )
    exporter = export_cls(
        connection_id_export=cfg["connection_id_export"],
        database=cfg["database"],
        schema=schema,
        table=cfg["table"],
        container_name=container_name,
    )
    return exporter.upload(local_parquet_path=parquet_path, **context)
