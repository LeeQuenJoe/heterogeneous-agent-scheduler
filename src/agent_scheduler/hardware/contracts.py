"""Serializable immutable resource and execution contracts."""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, fields, is_dataclass
from types import MappingProxyType, UnionType
from typing import Any, Literal, Protocol, Union, get_args, get_origin, get_type_hints

Kind = Literal["llm", "gpu", "cpu", "retrieval", "io"]
Status = Literal["succeeded", "failed", "timed_out", "cancelled", "rejected"]
Metric = int | float | None


_FIELD_TYPES: dict[type[Model], dict[str, Any]] = {}


def field_types(model: type[Model]) -> dict[str, Any]:
    if model not in _FIELD_TYPES:
        _FIELD_TYPES[model] = get_type_hints(model)
    return _FIELD_TYPES[model]


def _matches(value: Any, hint: Any) -> bool:
    origin = get_origin(hint)
    args = get_args(hint)
    if hint is Any:
        return True
    if origin is Literal:
        return any(type(value) is type(item) and value == item for item in args)
    if origin in (UnionType, Union):
        return any(_matches(value, alternative) for alternative in args)
    if origin is Mapping:
        return isinstance(value, Mapping) and all(
            _matches(k, args[0]) and _matches(v, args[1]) for k, v in value.items()
        )
    if origin is tuple and len(args) == 2 and args[1] is Ellipsis:
        return isinstance(value, tuple) and all(_matches(item, args[0]) for item in value)
    if hint is float:
        return type(value) in (int, float)
    if hint is int:
        return type(value) is int
    return isinstance(value, hint)


def _freeze(value: Any) -> Any:
    if isinstance(value, Mapping):
        if not all(isinstance(k, str) for k in value):
            raise ValueError("mapping keys must be strings")
        return MappingProxyType({k: _freeze(v) for k, v in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(v) for v in value)
    if value is None or isinstance(value, (str, int, Model)):
        return value
    if isinstance(value, float) and math.isfinite(value):
        return value
    raise ValueError("expected finite JSON data")


def to_dict(value: Any) -> dict[str, Any]:
    """Return an independent JSON object for a dataclass or mapping."""
    result = _plain(value)
    if not isinstance(result, dict):
        raise TypeError("expected a dataclass or mapping")
    return result


def _plain(value: Any) -> Any:
    if isinstance(value, Model):
        return value.to_dict()
    if is_dataclass(value) and not isinstance(value, type):
        return {f.name: _plain(getattr(value, f.name)) for f in fields(value)}
    if isinstance(value, Mapping):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    return value


@dataclass(frozen=True, kw_only=True, slots=True)
class Model:
    schema_version: Literal["1.0"] = "1.0"

    def __post_init__(self) -> None:
        for name, hint in field_types(type(self)).items():
            value = _freeze(getattr(self, name))
            if not _matches(value, hint):
                raise ValueError(f"{type(self).__name__}.{name} must match {hint}")
            object.__setattr__(self, name, value)

    def to_dict(self) -> dict[str, Any]:
        return {f.name: _plain(getattr(self, f.name)) for f in fields(self)}


@dataclass(frozen=True, kw_only=True, slots=True)
class PoolInfo(Model):
    pool_id: str
    kind: Kind
    device_ids: tuple[str, ...]
    model_id: str | None = None
    max_context_tokens: int | None = None
    capabilities: Mapping[str, bool | None] = field(default_factory=dict)

    def __post_init__(self) -> None:
        Model.__post_init__(self)
        if not self.pool_id:
            raise ValueError("invalid pool identity")
        if self.kind == "llm" and (not self.model_id or self.max_context_tokens is None):
            raise ValueError("LLM model_id and max_context_tokens required")
        if self.max_context_tokens is not None and self.max_context_tokens <= 0:
            raise ValueError("max_context_tokens must be positive")


@dataclass(frozen=True, kw_only=True, slots=True)
class PoolState(Model):
    pool_id: str
    instance_id: str | None = None
    deployment_key: str | None = None
    health: Literal["ready", "unavailable", "unknown"] = "unknown"
    age_ms: int | None = None
    metrics: Mapping[str, Metric] = field(default_factory=dict)
    source_event_id: str | None = None
    clock_id: str | None = None
    observed_ns: int | None = None

    def __post_init__(self) -> None:
        Model.__post_init__(self)
        if self.age_ms is not None and self.age_ms < 0:
            raise ValueError("negative age")


@dataclass(frozen=True, kw_only=True, slots=True)
class PerformanceSample(Model):
    run_id: str
    input_tokens: int
    output_tokens: int
    concurrency: int
    request_count: int
    request_latency_mean_ms: float | None = None
    ttft_p95_ms: float | None = None
    tpot_p95_ms: float | None = None
    output_throughput_tokens_s: float | None = None
    conditions: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        Model.__post_init__(self)
        if (
            min(self.input_tokens, self.output_tokens, self.request_count) < 0
            or self.concurrency < 1
        ):
            raise ValueError("invalid performance sample counts")


@dataclass(frozen=True, kw_only=True, slots=True)
class PerformanceProfile(Model):
    profile_id: str
    deployment_key: str
    measurement: Mapping[str, Any]
    samples: tuple[PerformanceSample, ...]

    def __post_init__(self) -> None:
        Model.__post_init__(self)
        if not self.profile_id or not self.deployment_key:
            raise ValueError("profile identity required")


@dataclass(frozen=True, kw_only=True, slots=True)
class Operation(Model):
    task_id: str
    op_id: str
    attempt_id: int
    pool_id: str
    kind: Kind
    payload: Mapping[str, Any] = field(default_factory=dict)
    demand: Mapping[str, Metric] = field(default_factory=dict)
    dependencies: tuple[str, ...] = ()
    timeout_s: float = 120

    def __post_init__(self) -> None:
        Model.__post_init__(self)
        if not all((self.task_id, self.op_id, self.pool_id)):
            raise ValueError("invalid operation identity or kind")
        if self.attempt_id < 0 or self.timeout_s <= 0:
            raise ValueError("invalid attempt or timeout")


@dataclass(frozen=True, kw_only=True, slots=True)
class ExecutionRecord(Model):
    task_id: str
    op_id: str
    attempt_id: int
    pool_id: str
    instance_id: str | None
    status: Status
    terminal_known: bool
    clock_id: str
    sent_ns: int | None = None
    first_output_ns: int | None = None
    end_ns: int | None = None
    backend_end_ns: int | None = None
    confirmed_ns: int | None = None
    actual_use: Mapping[str, Metric] | None = None
    unapplied_controls: tuple[str, ...] = ()
    error: str | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    cancel_confirmed: bool | None = None
    backend_status: str | None = None

    def __post_init__(self) -> None:
        Model.__post_init__(self)
        if not self.clock_id or self.attempt_id < 0:
            raise ValueError("invalid clock or attempt")
        if not self.terminal_known and (
            self.backend_end_ns is not None or self.confirmed_ns is not None
        ):
            raise ValueError("backend terminal timestamps require confirmation")


@dataclass(frozen=True, kw_only=True, slots=True)
class CatalogEvent(Model):
    event: Literal["pool_registered", "instance_changed", "health_changed", "profile_changed"]
    pool_id: str
    instance_id: str | None = None


@dataclass(frozen=True, kw_only=True, slots=True)
class CatalogSnapshot(Model):
    pools: Mapping[str, PoolInfo]
    states: Mapping[str, PoolState]
    profiles: Mapping[str, PerformanceProfile | None]
    observed_ns: int
    clock_id: str


class UnknownPool(KeyError):
    pass


class ResourceView(Protocol):
    def list_pools(self, kind: str | None = None) -> list[PoolInfo]: ...
    def get_state(self, pool_id: str) -> PoolState: ...
    def get_profile(self, pool_id: str) -> PerformanceProfile | None: ...
    def snapshot(self) -> CatalogSnapshot: ...
    def subscribe(self, events: set[str], callback: Callable[[CatalogEvent], None]) -> None: ...


class ResourceCatalog(ResourceView, Protocol):
    def register_pool(self, info: PoolInfo) -> None: ...
    def update_state(self, state: PoolState, observed_ns: int, clock_id: str) -> bool: ...
    def set_instance(self, state: PoolState, observed_ns: int, clock_id: str) -> bool: ...
    def update_metrics(
        self,
        pool_id: str,
        expected_instance_id: str,
        metrics: Mapping[str, Metric],
        observed_ns: int,
        clock_id: str,
        source_event_id: str | None = None,
    ) -> bool: ...
    def put_profile(self, profile: PerformanceProfile) -> None: ...


class ExecutionPort(Protocol):
    async def submit(
        self, op: Operation, expected_instance_id: str, options: Mapping[str, Any] | None = None
    ) -> ExecutionRecord: ...
    async def cancel(self, op_id: str, attempt_id: int) -> None: ...
