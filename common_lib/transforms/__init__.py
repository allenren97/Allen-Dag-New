"""Transform handlers selected by the ``handler`` field in transform YAML."""
from __future__ import annotations

from collections.abc import Callable
from typing import Any

from common_lib.transforms import helloworld1, helloworld2


TransformHandler = Callable[
    [dict[str, Any], str, dict[str, str]],
    str,
]

TRANSFORM_HANDLERS: dict[str, TransformHandler] = {
    "helloworld1": helloworld1.run,
    "helloworld2": helloworld2.run,
}

__all__ = ["TRANSFORM_HANDLERS", "TransformHandler"]
