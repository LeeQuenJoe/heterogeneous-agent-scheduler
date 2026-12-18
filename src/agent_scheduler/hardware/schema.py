"""JSON Schema shapes generated from the runtime hardware contract annotations."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import MISSING, fields
from types import UnionType
from typing import Any, Literal, Union, get_args, get_origin

from .contracts import (
    CatalogEvent,
    CatalogSnapshot,
    ExecutionRecord,
    Model,
    Operation,
    PerformanceProfile,
    PerformanceSample,
    PoolInfo,
    PoolState,
    field_types,
)

_MODELS = (
    PoolInfo,
    PoolState,
    PerformanceSample,
    PerformanceProfile,
    Operation,
    ExecutionRecord,
    CatalogEvent,
    CatalogSnapshot,
)
_PRIMITIVES = {str: "string", int: "integer", float: "number", bool: "boolean", type(None): "null"}


def _shape(hint: Any) -> dict[str, Any]:
    origin = get_origin(hint)
    args = get_args(hint)
    if hint is Any:
        return {}
    if hint in _PRIMITIVES:
        return {"type": _PRIMITIVES[hint]}
    if origin is Literal:
        return {"enum": list(args)}
    if origin in (UnionType, Union):
        return {"anyOf": [_shape(item) for item in args]}
    if origin is Mapping and args[0] is str:
        return {"type": "object", "additionalProperties": _shape(args[1])}
    if origin is tuple and len(args) == 2 and args[1] is Ellipsis:
        return {"type": "array", "items": _shape(args[0])}
    if hint in _MODELS:
        return {"$ref": f"#/$defs/{hint.__name__}"}
    raise TypeError(f"unsupported hardware schema annotation {hint!r}")


def hardware_schema(model: type[Model] | None = None) -> dict[str, Any]:
    """Return a Draft 2020-12 schema with an optional single-model root."""
    if model is not None and model not in _MODELS:
        raise ValueError("unknown hardware model")
    definitions: dict[str, Any] = {}
    for cls in _MODELS:
        definitions[cls.__name__] = {
            "type": "object",
            "properties": {name: _shape(hint) for name, hint in field_types(cls).items()},
            "required": [
                f.name for f in fields(cls) if f.default is MISSING and f.default_factory is MISSING
            ],
            "additionalProperties": False,
        }
    root = _shape(model) if model is not None else {"anyOf": [_shape(cls) for cls in _MODELS]}
    return {"$schema": "https://json-schema.org/draft/2020-12/schema", "$defs": definitions, **root}
