"""Event envelope and sample contract only; not seven-table/lifecycle acceptance.

validate_event returns path-qualified errors without modifying the record. The
JSON Schema covers structural constraints; Python also checks cross-field facts.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

SCHEMA = json.loads((Path(__file__).parent / "schemas/event-envelope.schema.json").read_text())


def _check(value: Any, schema: Any, path: Any, errors: Any) -> Any:
    if "$ref" in schema:
        schema = SCHEMA["$defs"][schema["$ref"].split("/")[-1]]
    types = schema.get("type", [])
    types = [types] if isinstance(types, str) else types
    matches = {
        "null": value is None,
        "object": type(value) is dict,
        "array": type(value) is list,
        "string": type(value) is str,
        "integer": type(value) is int,
        "boolean": type(value) is bool,
        "number": type(value) in (int, float),
    }
    if types and not any(matches.get(t, False) for t in types):
        errors.append(f"{path}:type")
        return
    if "enum" in schema and value not in schema["enum"]:
        errors.append(f"{path}:enum")
    if isinstance(value, str) and len(value) < schema.get("minLength", 0):
        errors.append(f"{path}:empty")
    if type(value) in (int, float):
        if (
            (type(value) is float and not math.isfinite(value))
            or value < schema.get("minimum", -math.inf)
            or value > schema.get("maximum", math.inf)
        ):
            errors.append(f"{path}:range")
    if isinstance(value, dict):
        for key in schema.get("required", []):
            if key not in value:
                errors.append(f"{path}.{key}:missing")
        props = schema.get("properties", {})
        for key, item in value.items():
            if key in props:
                _check(item, props[key], f"{path}.{key}", errors)
            elif schema.get("additionalProperties") is False:
                errors.append(f"{path}.{key}:unexpected")
            elif isinstance(schema.get("additionalProperties"), dict):
                _check(item, schema["additionalProperties"], f"{path}.{key}", errors)
    if isinstance(value, list) and "items" in schema:
        for i, item in enumerate(value):
            _check(item, schema["items"], f"{path}[{i}]", errors)


def validate_event(row: Any) -> Any:
    errors: list[str] = []
    # Reject non-JSON objects and nonfinite numbers even inside unconstrained payloads.
    try:

        def walk(value: Any) -> Any:
            if type(value) is dict:
                if any(type(k) is not str for k in value):
                    raise ValueError()
                for v in value.values():
                    walk(v)
            elif type(value) is list:
                for v in value:
                    walk(v)
            elif type(value) not in (str, int, float, bool, type(None)):
                raise ValueError()

        walk(row)
        json.dumps(row, allow_nan=False)
    except (ValueError, TypeError, OverflowError, RecursionError):
        return ["event:not_finite_json"]
    _check(row, SCHEMA, "event", errors)
    if errors:
        return errors
    if row["clock_id"] == row["emitted_clock_id"] and row["t_ns"] > row["emitted_ns"]:
        errors.append("event:occurrence_after_receipt")
    if row["type"] == "sample_collected":
        sample = row["payload"].get("sample")
        _check(sample, SCHEMA["$defs"]["sample"], "event.payload.sample", errors)
        if errors:
            return errors
        start, end = sample["collect_start_ns"], sample["collect_end_ns"]
        if start > end:
            errors.append("sample:collection_time_order")
        if sample["clock_id"] == row["emitted_clock_id"] and end > row["emitted_ns"]:
            errors.append("sample:collection_after_receipt")
        metrics, validity = sample["metrics"], sample["metric_validity"]
        if set(metrics) != set(validity):
            errors.append("sample:metric_validity_keys")
        for key, value in metrics.items():
            if validity.get(key) is True and value is None:
                errors.append(f"sample.metrics.{key}:valid_null")
            if validity.get(key) is False and value is not None:
                errors.append(f"sample.metrics.{key}:invalid_non_null")
        if sample["valid"] and (sample["errors"] or not all(validity.values())):
            errors.append("sample:validity_contradiction")
        if not sample["valid"] and not sample["errors"]:
            errors.append("sample:invalid_without_error")
    return errors


TABLE_SCHEMA = json.loads((Path(__file__).parent / "schemas/tables-v1.schema.json").read_text())
PRIMARY_KEYS = {
    "runs": ("run_id",),
    "tasks": ("run_id", "task_id"),
    "calls": ("run_id", "call_id", "attempt_id"),
    "edges": ("run_id", "from_call", "to_call"),
    "events": ("run_id", "seq"),
    "samples": ("run_id", "scope", "pool_id", "instance_id", "collection_seq"),
    "controls": ("run_id", "request_id"),
}


def validate_tables(tables: Any) -> list[str]:
    errors: list[str] = []
    _check(tables, TABLE_SCHEMA, "tables", errors)
    if errors:
        return errors
    for table, fields in PRIMARY_KEYS.items():
        seen = set()
        for row in tables[table]:
            key = tuple(row[field] for field in fields)
            if any(type(item) not in (str, int, type(None)) for item in key):
                errors.append(f"invalid_projection_key:{table}")
                continue
            if key in seen:
                errors.append(f"duplicate_projection_key:{table}:{key}")
            seen.add(key)
    return errors
