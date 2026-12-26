"""OpenTelemetry. The ADOT layer sets it up before our handler is imported.

Outside Lambda nothing sets it up, and every call here does nothing.
"""

import functools
import logging
import os
from collections.abc import Callable, Generator
from contextlib import contextmanager
from typing import Any

import boto3
from opentelemetry import trace
from opentelemetry.trace import SpanContext, Status, StatusCode, TraceFlags

from shared.trace_context import parse_context

# Attributes named in this list become searchable annotations in X-Ray.
INDEXED = "aws.xray.annotations"


class OtelBackend:
    def __init__(self) -> None:
        self._tracer = trace.get_tracer("ai-obs")
        self._cold = True
        # Fast start has no metrics part, and the layer would log a warning about it on every run.
        logging.getLogger("opentelemetry.instrumentation.aws_lambda").setLevel(logging.ERROR)
        # Must run before the AWS SDK's own handler. That one writes the position of the whole
        # function into the header, and OpenTelemetry then leaves the header alone. Spans in SQS and
        # AgentCore would have the wrong parent.
        boto3.setup_default_session()
        events = boto3.DEFAULT_SESSION.events  # type: ignore[union-attr]
        events.register_first("before-call", _add_trace_header)

    @contextmanager
    def span(self, name: str, annotations: dict[str, str]) -> Generator[None, None, None]:
        attributes: dict[str, Any] = dict(annotations)
        if annotations:
            attributes[INDEXED] = list(annotations)
        with self._tracer.start_as_current_span(
            name, attributes=attributes, record_exception=False, set_status_on_exception=False
        ) as span:
            try:
                yield
            except Exception as error:
                _mark_failed(span, error)
                raise

    def link(self, context: str | None, relation: str) -> None:
        parts = parse_context(context)
        if parts is None:
            return
        trace_id, span_id, flags = parts
        target = SpanContext(trace_id, span_id, is_remote=True, trace_flags=TraceFlags(flags))
        trace.get_current_span().add_link(target, {"relation": relation})

    def context(self) -> str | None:
        current = trace.get_current_span().get_span_context()
        if not current.is_valid:
            return None
        return f"00-{current.trace_id:032x}-{current.span_id:016x}-{current.trace_flags:02x}"

    def handler(self, function: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(function)
        def wrapper(event: Any, context: Any) -> Any:
            span = trace.get_current_span()
            if not span.is_recording():
                return function(event, context)
            span.set_attribute("faas.coldstart", self._cold)
            self._cold = False
            # The layer would copy the error text and stack trace into the span. Keep the type only.
            span.record_exception = _record_nothing  # type: ignore[method-assign]
            try:
                return function(event, context)
            except Exception as error:
                _mark_failed(span, error)
                raise

        return wrapper


def _add_trace_header(params: dict[str, Any], **_kwargs: Any) -> None:
    current = trace.get_current_span().get_span_context()
    if not current.is_valid:
        return
    trace_id = f"{current.trace_id:032x}"
    sampled = int(current.trace_flags.sampled)
    header = f"Root=1-{trace_id[:8]}-{trace_id[8:]};Parent={current.span_id:016x};Sampled={sampled}"
    # Lambda uses Lineage to stop functions that call each other forever.
    lineage = [p for p in os.getenv("_X_AMZN_TRACE_ID", "").split(";") if p.startswith("Lineage=")]
    params["headers"]["X-Amzn-Trace-Id"] = ";".join([header, *lineage])


def _mark_failed(span: trace.Span, error: Exception) -> None:
    kind = type(error).__name__
    span.set_attribute("error.type", kind)
    span.set_status(Status(StatusCode.ERROR, kind))


def _record_nothing(*_args: Any, **_kwargs: Any) -> None:
    return None
