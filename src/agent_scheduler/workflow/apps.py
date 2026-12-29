"""Versioned, trusted document applications. No imports from user input."""

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from . import document, review
from .scheduler import Node, Request, Scheduler

DEFAULT = "document-v1"


@dataclass(frozen=True)
class Application:
    key: str
    title: str
    template: str
    run: Callable[[str, Scheduler], Awaitable[document.State]]
    plan: Callable[[int], list[Node]]
    expected: Callable[[list[str], list[str]], Request]


def catalog(*apps: Application) -> Mapping[str, Application]:
    result = {app.key: app for app in apps}
    if len(result) != len(apps) or len({a.template for a in apps}) != len(apps):
        raise ValueError("duplicate application or template")
    return MappingProxyType(result)


APPS = catalog(
    Application(
        DEFAULT, "文档导读", "document_analysis", document.analyze, document.plan, document.expected
    ),
    Application(
        "review-v1", "条件审阅", "document_review", review.analyze, review.plan, review.expected
    ),
)


def resolve(manifest: dict[str, Any]) -> Application:
    key = manifest.get("application", DEFAULT)
    if not isinstance(key, str) or key not in APPS:
        raise ValueError("unknown application version")
    app = APPS[key]
    if not manifest["tasks"] or any(t["template"] != app.template for t in manifest["tasks"]):
        raise ValueError("application and task template disagree")
    return app
