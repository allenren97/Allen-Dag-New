"""Read a YAML file into a mapping."""
from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml


class YamlConfigError(ValueError):
    """Raised when a config file is missing or not a mapping."""


def load_yaml_mapping(path: Path | str) -> dict[str, Any]:
    yaml_path = Path(path)
    with yaml_path.open("r", encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh) or {}
    if not isinstance(cfg, dict):
        raise YamlConfigError(f"YAML at {yaml_path} did not parse to a mapping")
    return cfg
