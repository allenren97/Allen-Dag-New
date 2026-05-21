"""Resolve per-table stage configs from conventional paths under a DAG folder."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from common_lib.config.load_yaml import YamlConfigError, load_yaml_mapping


class TableConfigError(YamlConfigError):
    """Raised when stage config files are missing or invalid."""


@dataclass(frozen=True)
class TableConfig:
    """Resolved paths and flags for one table TaskGroup."""

    table_name: str
    dag_dir: Path
    extract_path: Path
    upload_path: Path
    include_transform: bool
    transform_path: Path | None


def _coerce_bool(value: Any, *, field: str, source: Path) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in ("true", "yes", "1", "on"):
            return True
        if normalized in ("false", "no", "0", "off", ""):
            return False
    raise TableConfigError(
        f"{source}: field {field!r} must be a boolean; got {value!r}"
    )


def _stage_path(dag_dir: Path, stage: str, table_name: str) -> Path:
    return (dag_dir / "config" / stage / f"{table_name}.yaml").resolve()


def discover_table_names(dag_dir: Path | str) -> list[str]:
    """Return table names from ``config/extract/*.yaml`` stems, sorted."""
    extract_dir = Path(dag_dir) / "config" / "extract"
    if not extract_dir.is_dir():
        return []
    return sorted(p.stem for p in extract_dir.glob("*.yaml"))


def load_table_config(dag_dir: Path | str, table_name: str) -> TableConfig:
    """
    Load a table by convention:

    * ``config/extract/<table>.yaml`` — required; may set ``include_transform``.
    * ``config/upload/<table>.yaml`` — required.
    * ``config/transform/<table>.yaml`` — required when ``include_transform`` is true.
    """
    dag_dir = Path(dag_dir).resolve()
    extract_path = _stage_path(dag_dir, "extract", table_name)
    upload_path = _stage_path(dag_dir, "upload", table_name)
    transform_path = _stage_path(dag_dir, "transform", table_name)

    if not extract_path.is_file():
        raise TableConfigError(f"Missing extract config: {extract_path}")
    if not upload_path.is_file():
        raise TableConfigError(f"Missing upload config: {upload_path}")

    extract_cfg = load_yaml_mapping(extract_path)
    include_transform = _coerce_bool(
        extract_cfg.get("include_transform"),
        field="include_transform",
        source=extract_path,
    )

    resolved_transform: Path | None = None
    if include_transform:
        if not transform_path.is_file():
            raise TableConfigError(
                f"{extract_path}: include_transform is true but "
                f"missing {transform_path}"
            )
        resolved_transform = transform_path

    return TableConfig(
        table_name=table_name,
        dag_dir=dag_dir,
        extract_path=extract_path,
        upload_path=upload_path,
        include_transform=include_transform,
        transform_path=resolved_transform,
    )
