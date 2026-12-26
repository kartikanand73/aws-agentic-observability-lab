"""The only module that business code uses for tracing.

`TRACING_BACKEND` picks the library for a function, and only that library is loaded, so AWS
calls are never recorded twice:

- `otel`: OpenTelemetry, from the AWS Distro for OpenTelemetry (ADOT) Lambda layer.
- `xray`: the X-Ray SDK through Powertools. Its support ends on 2027-02-25. Kept as the way back.

Both add the current trace header to AWS calls, which is how SQS and AgentCore receive it.
"""

import os
from collections.abc import Callable
from contextlib import AbstractContextManager
from typing import Any, Protocol

from shared.trace_context import (
    context_from_header,
    current_trace_id,
    trace_id_from_header,
)

__all__ = [
    "context_from_header",
    "current_context",
    "current_trace_id",
    "link_to",
    "record_span",
    "trace_handler",
    "trace_id_from_header",
]


class Backend(Protocol):
    def span(self, name: str, annotations: dict[str, str]) -> AbstractContextManager[None]: ...
    def link(self, context: str | None, relation: str) -> None: ...
    def context(self) -> str | None: ...
    def handler(self, function: Callable[..., Any]) -> Callable[..., Any]: ...


def _load() -> Backend:
    name = os.getenv("TRACING_BACKEND", "xray")
    if name == "otel":
        from shared.tracing_otel import OtelBackend

        return OtelBackend()
    if name == "xray":
        from shared.tracing_xray import XRayBackend

        return XRayBackend()
    raise ValueError(f"unknown TRACING_BACKEND: {name}")


_backend = _load()


def record_span(name: str, **annotations: str | None) -> AbstractContextManager[None]:
    """Time a unit of work. Annotations are searchable; None values are left out."""
    return _backend.span(name, {k: v for k, v in annotations.items() if v is not None})


def link_to(context: str | None, relation: str) -> None:
    """Link the current span to earlier work in another trace, without joining the two traces.

    X-Ray SDK functions ignore this: that library has no API for links.
    """
    _backend.link(context, relation)


def current_context() -> str | None:
    """Where we are now, in W3C form, to save or send so that later work can link back."""
    return _backend.context()


def trace_handler(function: Callable[..., Any]) -> Callable[..., Any]:
    """Prepare a Lambda handler for tracing. Never records its event, result or error text."""
    return _backend.handler(function)
