"""Load table configs and stage YAML for TaskGroup building."""
from __future__ import annotations

from common_lib.config.load_yaml import load_yaml_mapping
from common_lib.config.table_config import (
    TableConfig,
    TableConfigError,
    discover_table_names,
    load_table_config,
)

__all__ = [
    "TableConfig",
    "TableConfigError",
    "discover_table_names",
    "load_table_config",
    "load_yaml_mapping",
]
