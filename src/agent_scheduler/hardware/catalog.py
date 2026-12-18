"""In-process catalog with instance-fenced observations and immutable snapshots."""

from __future__ import annotations

import asyncio
import time
import warnings
from collections.abc import Callable, Mapping
from dataclasses import replace
from threading import RLock

from .contracts import (
    CatalogEvent,
    CatalogSnapshot,
    Metric,
    PerformanceProfile,
    PoolInfo,
    PoolState,
    ResourceView,
    UnknownPool,
)

_STARTUP_METRICS = frozenset({"kv_capacity_tokens", "kv_block_tokens"})


class Catalog:
    def __init__(
        self, clock: Callable[[], int] = time.monotonic_ns, clock_id: str = "monotonic"
    ) -> None:
        if not clock_id:
            raise ValueError("clock_id required")
        self._clock = clock
        self._clock_id = clock_id
        self._lock = RLock()
        self._pools: dict[str, PoolInfo] = {}
        self._states: dict[str, PoolState] = {}
        self._retired: dict[str, set[str]] = {}
        self._profiles: dict[tuple[str, str], PerformanceProfile] = {}
        self._current: dict[str, PerformanceProfile] = {}
        self._listeners: list[
            tuple[frozenset[str], asyncio.AbstractEventLoop, Callable[[CatalogEvent], None]]
        ] = []

    def view(self) -> ResourceView:
        return _ReadView(self)

    def _emit(self, event: CatalogEvent) -> None:
        for names, loop, callback in self._listeners.copy():
            if loop.is_closed():
                self._listeners.remove((names, loop, callback))
            elif event.event in names:
                try:
                    loop.call_soon_threadsafe(callback, event)
                except RuntimeError:
                    if not loop.is_closed():
                        raise
                    self._listeners.remove((names, loop, callback))

    def subscribe(self, events: set[str], callback: Callable[[CatalogEvent], None]) -> None:
        loop = asyncio.get_running_loop()
        with self._lock:
            self._listeners.append((frozenset(events), loop, callback))

    def list_pools(self, kind: str | None = None) -> list[PoolInfo]:
        with self._lock:
            return [p for _, p in sorted(self._pools.items()) if kind is None or p.kind == kind]

    def register_pool(self, info: PoolInfo) -> None:
        with self._lock:
            old = self._pools.get(info.pool_id)
            if old == info:
                return
            if old and (old.kind, old.device_ids, old.model_id) != (
                info.kind,
                info.device_ids,
                info.model_id,
            ):
                raise ValueError("pool identity conflict")
            if any(
                p.pool_id != info.pool_id and set(p.device_ids).intersection(info.device_ids)
                for p in self._pools.values()
            ):
                warnings.warn("overlapping devices unsupported", stacklevel=2)
            self._pools[info.pool_id] = info
            if old is None:
                self._states[info.pool_id] = PoolState(pool_id=info.pool_id)
                self._retired[info.pool_id] = set()
            self._emit(CatalogEvent(event="pool_registered", pool_id=info.pool_id))

    def _state(self, pool_id: str) -> PoolState:
        try:
            return self._states[pool_id]
        except KeyError:
            raise UnknownPool(pool_id) from None

    @staticmethod
    def _aged(state: PoolState, now: int) -> PoolState:
        if state.observed_ns is None:
            return state
        if now < state.observed_ns:
            raise ValueError("catalog clock precedes observation")
        return replace(state, age_ms=(now - state.observed_ns) // 1_000_000)

    def get_state(self, pool_id: str) -> PoolState:
        with self._lock:
            return self._aged(self._state(pool_id), self._clock())

    def _validate_time(self, observed_ns: int, clock_id: str) -> None:
        if clock_id != self._clock_id or not 0 <= observed_ns <= self._clock():
            raise ValueError("foreign clock or invalid observation timestamp")

    def set_instance(self, state: PoolState, observed_ns: int, clock_id: str) -> bool:
        """Startup/health writer. Replacing an instance retires its ID permanently."""
        with self._lock:
            old = self._state(state.pool_id)
            self._validate_time(observed_ns, clock_id)
            if (state.clock_id is not None and state.clock_id != clock_id) or (
                state.observed_ns is not None and state.observed_ns != observed_ns
            ):
                raise ValueError("conflicting observation provenance")
            retired = self._retired[state.pool_id]
            if state.instance_id in retired or (
                old.observed_ns is not None and observed_ns < old.observed_ns
            ):
                return False
            if old.instance_id != state.instance_id and old.instance_id is not None:
                retired.add(old.instance_id)
            self._states[state.pool_id] = replace(
                state, observed_ns=observed_ns, clock_id=clock_id, age_ms=None
            )
            if state.instance_id != old.instance_id:
                self._emit(
                    CatalogEvent(
                        event="instance_changed",
                        pool_id=state.pool_id,
                        instance_id=state.instance_id,
                    )
                )
            if state.health != old.health:
                self._emit(
                    CatalogEvent(
                        event="health_changed", pool_id=state.pool_id, instance_id=state.instance_id
                    )
                )
            return True

    def update_state(self, state: PoolState, observed_ns: int, clock_id: str) -> bool:
        """Full state replacement by the same trusted writer as set_instance."""
        return self.set_instance(state, observed_ns, clock_id)

    def update_metrics(
        self,
        pool_id: str,
        expected_instance_id: str,
        metrics: Mapping[str, Metric],
        observed_ns: int,
        clock_id: str,
        source_event_id: str | None = None,
    ) -> bool:
        with self._lock:
            old = self._state(pool_id)
            self._validate_time(observed_ns, clock_id)
            if _STARTUP_METRICS.intersection(metrics):
                raise ValueError("capacity belongs to the startup writer")
            if (
                not expected_instance_id
                or expected_instance_id != old.instance_id
                or (old.observed_ns is not None and observed_ns < old.observed_ns)
            ):
                return False
            startup = {k: v for k, v in old.metrics.items() if k in _STARTUP_METRICS}
            self._states[pool_id] = replace(
                old,
                metrics={**startup, **metrics},
                observed_ns=observed_ns,
                clock_id=clock_id,
                source_event_id=source_event_id,
            )
            return True

    def put_profile(self, profile: PerformanceProfile) -> None:
        key = (profile.deployment_key, profile.profile_id)
        with self._lock:
            if key in self._profiles:
                if self._profiles[key] != profile:
                    raise ValueError("profile version is immutable")
                return
            self._profiles[key] = profile
            self._current[profile.deployment_key] = profile
            for pool_id, state in self._states.items():
                if state.deployment_key == profile.deployment_key:
                    self._emit(
                        CatalogEvent(
                            event="profile_changed", pool_id=pool_id, instance_id=state.instance_id
                        )
                    )

    def get_profile_version(
        self, deployment_key: str, profile_id: str
    ) -> PerformanceProfile | None:
        with self._lock:
            return self._profiles.get((deployment_key, profile_id))

    def get_profile(self, pool_id: str) -> PerformanceProfile | None:
        with self._lock:
            deployment = self._state(pool_id).deployment_key
            return self._current.get(deployment) if deployment is not None else None

    def snapshot(self) -> CatalogSnapshot:
        with self._lock:
            now = self._clock()
            return CatalogSnapshot(
                clock_id=self._clock_id,
                observed_ns=now,
                pools=self._pools,
                states={k: self._aged(s, now) for k, s in self._states.items()},
                profiles={k: self.get_profile(k) for k in self._pools},
            )


class _ReadView:
    def __init__(self, catalog: Catalog) -> None:
        self.__catalog = catalog

    def list_pools(self, kind: str | None = None) -> list[PoolInfo]:
        return self.__catalog.list_pools(kind)

    def get_state(self, pool_id: str) -> PoolState:
        return self.__catalog.get_state(pool_id)

    def get_profile(self, pool_id: str) -> PerformanceProfile | None:
        return self.__catalog.get_profile(pool_id)

    def snapshot(self) -> CatalogSnapshot:
        return self.__catalog.snapshot()

    def subscribe(self, events: set[str], callback: Callable[[CatalogEvent], None]) -> None:
        self.__catalog.subscribe(events, callback)
